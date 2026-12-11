package ext4

import (
	"bytes"
	"container/list"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"sort"
	"strings"
	"sync"
	"testing"
)

const (
	walkTestBlockSize      = 4096
	walkTestInodeSize      = 256
	walkTestBlocksPerGroup = 32768 // 128 MiB, as mkfs.ext4 makes with 4 KiB blocks
	walkTestInodesPerGroup = 8192
	walkTestGroups         = 64 // 8 GiB

	// The scanner that reads disk snapshots fetches 512 KiB blocks and keeps
	// 128 of them, and keeps 2,048 inodes in its inode cache.
	snapshotBlockSize   = 512 << 10
	snapshotCacheBlocks = 128
	inodeCacheEntries   = 2048
)

// sparseDisk is a disk image that holds only the blocks written to it. The
// other blocks read as zeros.
type sparseDisk map[int64][]byte

func (d sparseDisk) write(off int64, p []byte) {
	for len(p) > 0 {
		block, ok := d[off/walkTestBlockSize]
		if !ok {
			block = make([]byte, walkTestBlockSize)
			d[off/walkTestBlockSize] = block
		}
		n := copy(block[off%walkTestBlockSize:], p)
		p, off = p[n:], off+int64(n)
	}
}

func (d sparseDisk) ReadAt(p []byte, off int64) (int, error) {
	for i := range p {
		p[i] = 0
	}
	for n := 0; n < len(p); {
		pos := off + int64(n)
		if block, ok := d[pos/walkTestBlockSize]; ok {
			copy(p[n:], block[pos%walkTestBlockSize:])
		}
		n += walkTestBlockSize - int(pos%walkTestBlockSize)
	}
	return len(p), nil
}

// testDisk builds an ext4 disk with walkTestGroups block groups. Each group has
// its inode table at its start and its data blocks after it, as on a disk made
// by mkfs.ext4.
type testDisk struct {
	disk      sparseDisk
	nextInode [walkTestGroups]int64
	nextBlock [walkTestGroups]int64

	// dirBlocks holds the byte ranges of the directory blocks.
	dirBlocks [][2]int64
	// files holds what a walk sees for each path; see walkResult.
	files map[string]string
}

type testDirEntry struct {
	name     string
	ino      int64
	fileType uint8
}

func newTestDisk() *testDisk {
	d := &testDisk{disk: make(sparseDisk), files: make(map[string]string)}
	inodeTableBlocks := int64(walkTestInodesPerGroup * walkTestInodeSize / walkTestBlockSize)
	for g := 0; g < walkTestGroups; g++ {
		d.nextInode[g] = int64(g)*walkTestInodesPerGroup + 1
		d.nextBlock[g] = int64(g)*walkTestBlocksPerGroup + 2 + inodeTableBlocks
	}
	d.nextInode[0] = 11 // the first inode that is not reserved
	return d
}

func (d *testDisk) newInode(group int) int64 {
	ino := d.nextInode[group]
	d.nextInode[group]++
	return ino
}

func (d *testDisk) allocBlocks(group int, n int64) int64 {
	b := d.nextBlock[group]
	d.nextBlock[group] += n
	return b
}

func (d *testDisk) inodeTableBlock(group int) int64 {
	return int64(group)*walkTestBlocksPerGroup + 2
}

func (d *testDisk) writeInode(ino int64, inode *Inode) {
	var buf bytes.Buffer
	binary.Write(&buf, binary.LittleEndian, inode)
	group := int((ino - 1) / walkTestInodesPerGroup)
	index := (ino - 1) % walkTestInodesPerGroup
	d.disk.write(d.inodeTableBlock(group)*walkTestBlockSize+index*walkTestInodeSize, buf.Bytes())
}

// writeDir writes the entries of directory ino to blocks of group. The last
// entry of each block takes the rest of the block, as in ext4.
func (d *testDisk) writeDir(ino int64, group int, entries []testDirEntry) {
	var blocks [][]byte
	var block []byte
	last := -1
	for _, e := range entries {
		entry := buildDirEntry(uint32(e.ino), e.name, e.fileType)
		if len(block)+len(entry) > walkTestBlockSize {
			binary.LittleEndian.PutUint16(block[last+4:], uint16(walkTestBlockSize-last))
			blocks = append(blocks, block)
			block = nil
		}
		last = len(block)
		block = append(block, entry...)
	}
	binary.LittleEndian.PutUint16(block[last+4:], uint16(walkTestBlockSize-last))
	blocks = append(blocks, block)

	start := d.allocBlocks(group, int64(len(blocks)))
	for i, b := range blocks {
		d.disk.write((start+int64(i))*walkTestBlockSize, b)
	}
	d.dirBlocks = append(d.dirBlocks, [2]int64{start * walkTestBlockSize, (start + int64(len(blocks))) * walkTestBlockSize})

	inode := &Inode{Mode: 0x4000 | 0755, Flags: EXTENTS_FL, SizeLo: uint32(len(blocks) * walkTestBlockSize)}
	setExtent(inode, 0, uint16(len(blocks)), uint32(start))
	d.writeInode(ino, inode)
}

// writeFile writes a regular file ino with content to group, and records what
// a walk sees for it at path.
func (d *testDisk) writeFile(path string, ino int64, group int, content string) {
	inode := &Inode{Mode: 0x8000 | 0644, Flags: EXTENTS_FL, SizeLo: uint32(len(content))}
	if content == "" {
		var buf bytes.Buffer
		binary.Write(&buf, binary.LittleEndian, &ExtentHeader{Magic: 0xF30A, Max: 4})
		copy(inode.BlockOrExtents[:], buf.Bytes())
	} else {
		start := d.allocBlocks(group, 1)
		d.disk.write(start*walkTestBlockSize, []byte(content))
		setExtent(inode, 0, 1, uint32(start))
	}
	d.writeInode(ino, inode)

	result := fmt.Sprintf("-rw-r--r-- %d", len(content))
	if !strings.HasSuffix(path, ".so") {
		result += fmt.Sprintf(" %x", crc32.ChecksumIEEE([]byte(content)))
	}
	d.files[path] = result
}

// newScatteredDisk builds a directory like the many entries of /usr/lib: 300
// directories next to 2,000 files, more entries than the inode cache holds.
// The directories are spread over 63 block groups, each with its files in the
// same group, as ext4 spreads directories over the groups.
//
//	/scattered/0001.so ... 2000.so
//	/scattered/app-001 ... app-300/
//	    01.so ... 70.so
//	    config
func newScatteredDisk() *testDisk {
	d := newTestDisk()

	var scattered []testDirEntry
	for i := 1; i <= 2000; i++ {
		name := fmt.Sprintf("%04d.so", i)
		ino := d.newInode(0)
		d.writeFile("/scattered/"+name, ino, 0, "")
		scattered = append(scattered, testDirEntry{name, ino, 1})
	}
	for i := 1; i <= 300; i++ {
		group := 1 + i%(walkTestGroups-1)
		name := fmt.Sprintf("app-%03d", i)
		var app []testDirEntry
		for j := 1; j <= 70; j++ {
			file := fmt.Sprintf("%02d.so", j)
			ino := d.newInode(group)
			d.writeFile("/scattered/"+name+"/"+file, ino, group, "")
			app = append(app, testDirEntry{file, ino, 1})
		}
		ino := d.newInode(group)
		d.writeFile("/scattered/"+name+"/config", ino, group, fmt.Sprintf("%03d\n", i))
		app = append(app, testDirEntry{"config", ino, 1})

		dirIno := d.newInode(group)
		d.writeDir(dirIno, group, app)
		d.files["/scattered/"+name] = "drwxr-xr-x"
		scattered = append(scattered, testDirEntry{name, dirIno, 2})
	}

	scatteredIno := d.newInode(0)
	d.writeDir(scatteredIno, 0, scattered)
	d.files["/scattered"] = "drwxr-xr-x"
	d.writeDir(rootInodeNumber, 0, []testDirEntry{{"scattered", scatteredIno, 2}})
	return d
}

func (d *testDisk) open(t *testing.T, r io.ReaderAt, cache Cache[string, any]) *FileSystem {
	t.Helper()
	gds := make([]GroupDescriptor, walkTestGroups)
	for g := range gds {
		gds[g].InodeTableLo = uint32(d.inodeTableBlock(g))
	}
	return &FileSystem{
		r: io.NewSectionReader(r, 0, walkTestGroups*walkTestBlocksPerGroup*walkTestBlockSize),
		sb: Superblock{
			LogBlockSize:  2,
			BlockPerGroup: walkTestBlocksPerGroup,
			InodePerGroup: walkTestInodesPerGroup,
			InodeSize:     walkTestInodeSize,
		},
		gds:   gds,
		cache: cache,
	}
}

// walkResult walks fsys as a scanner does: it lists each directory, and opens
// and reads the files whose names do not end with .so. It returns the mode and
// size of each path, and the checksum of the files read.
func walkResult(fsys fs.FS, root string) (map[string]string, error) {
	files := make(map[string]string)
	err := fs.WalkDir(fsys, root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == "/" {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		if fi.IsDir() {
			files[path] = fi.Mode().String()
			return nil
		}
		result := fmt.Sprintf("%s %d", fi.Mode(), fi.Size())
		if !strings.HasSuffix(path, ".so") {
			f, err := fsys.Open(strings.TrimPrefix(path, "/"))
			if err != nil {
				return err
			}
			defer f.Close()
			b, err := io.ReadAll(f)
			if err != nil {
				return err
			}
			result += fmt.Sprintf(" %x", crc32.ChecksumIEEE(b))
		}
		files[path] = result
		return nil
	})
	return files, err
}

// readCounter counts the ReadAt calls, and the 512 KiB blocks that a reader
// of disk snapshots would fetch with an LRU cache of cacheBlocks blocks.
type readCounter struct {
	r io.ReaderAt

	mu          sync.Mutex
	calls       []readCall
	cacheBlocks int
	cache       *lruCache[int64, struct{}]
	fetches     int
}

type readCall struct{ off, end int64 }

func newReadCounter(r io.ReaderAt, cacheBlocks int) *readCounter {
	return &readCounter{r: r, cacheBlocks: cacheBlocks, cache: newLRUCache[int64, struct{}](cacheBlocks)}
}

func (c *readCounter) ReadAt(p []byte, off int64) (int, error) {
	c.mu.Lock()
	c.calls = append(c.calls, readCall{off, off + int64(len(p))})
	for i := off / snapshotBlockSize; i <= (off+int64(len(p))-1)/snapshotBlockSize; i++ {
		if _, ok := c.cache.Get(i); !ok {
			c.cache.Add(i, struct{}{})
			c.fetches++
		}
	}
	c.mu.Unlock()
	return c.r.ReadAt(p, off)
}

// readsOf returns how many ReadAt calls read from [off, end).
func (c *readCounter) readsOf(off, end int64) int {
	n := 0
	for _, call := range c.calls {
		if call.off < end && off < call.end {
			n++
		}
	}
	return n
}

// lruCache is a small LRU cache, like the inode cache that callers pass to NewFS.
type lruCache[K comparable, V any] struct {
	mu    sync.Mutex
	size  int
	order *list.List
	items map[K]*list.Element
}

type lruItem[K comparable, V any] struct {
	key   K
	value V
}

func newLRUCache[K comparable, V any](size int) *lruCache[K, V] {
	return &lruCache[K, V]{size: size, order: list.New(), items: make(map[K]*list.Element)}
}

func (c *lruCache[K, V]) Add(key K, value V) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[key]; ok {
		e.Value = lruItem[K, V]{key, value}
		c.order.MoveToFront(e)
		return false
	}
	c.items[key] = c.order.PushFront(lruItem[K, V]{key, value})
	if c.order.Len() <= c.size {
		return false
	}
	oldest := c.order.Back()
	c.order.Remove(oldest)
	delete(c.items, oldest.Value.(lruItem[K, V]).key)
	return true
}

func (c *lruCache[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.items[key]
	if !ok {
		var zero V
		return zero, false
	}
	c.order.MoveToFront(e)
	return e.Value.(lruItem[K, V]).value, true
}

func TestWalkReadsEachDirectoryBlockOnce(t *testing.T) {
	disk := newScatteredDisk()

	for _, cacheBlocks := range []int{32, snapshotCacheBlocks} {
		t.Run(fmt.Sprintf("%d blocks", cacheBlocks), func(t *testing.T) {
			counter := newReadCounter(disk.disk, cacheBlocks)
			fsys := disk.open(t, counter, newLRUCache[string, any](inodeCacheEntries))

			got, err := walkResult(fsys, "/")
			if err != nil {
				t.Fatalf("walk failed: %v", err)
			}
			if len(got) != len(disk.files) {
				t.Errorf("walk saw %d paths, want %d", len(got), len(disk.files))
			}
			// Each directory is listed once in the walk, and neither the walk nor
			// Open lists its ancestors again.
			total, most := 0, 0
			for _, b := range disk.dirBlocks {
				n := counter.readsOf(b[0], b[1])
				total += n
				if n > most {
					most = n
				}
			}
			t.Logf("ReadAt calls: %d, reads of directory blocks: %d (at most %d of one directory), "+
				"%d KiB blocks fetched with a cache of %d blocks: %d",
				len(counter.calls), total, most, snapshotBlockSize>>10, cacheBlocks, counter.fetches)
			if total != len(disk.dirBlocks) || most != 1 {
				t.Errorf("directories were read %d times in all and at most %d times each, want each once",
					total, most)
			}
		})
	}
}

func TestWalkSeesAllFiles(t *testing.T) {
	disk := newScatteredDisk()
	for name, cache := range map[string]Cache[string, any]{
		"no inode cache":    nil,
		"inode cache":       newLRUCache[string, any](inodeCacheEntries),
		"small inode cache": newLRUCache[string, any](16),
	} {
		t.Run(name, func(t *testing.T) {
			fsys := disk.open(t, disk.disk, cache)
			if cache == nil {
				fsys.cache = &mockCache[string, any]{}
			}
			got, err := walkResult(fsys, "/")
			if err != nil {
				t.Fatalf("walk failed: %v", err)
			}
			assertSameFiles(t, got, disk.files)
		})
	}
}

func assertSameFiles(t *testing.T, got, want map[string]string) {
	t.Helper()
	var diffs []string
	for path, w := range want {
		if g, ok := got[path]; !ok {
			diffs = append(diffs, fmt.Sprintf("%s: missing", path))
		} else if g != w {
			diffs = append(diffs, fmt.Sprintf("%s: got %q, want %q", path, g, w))
		}
	}
	for path := range got {
		if _, ok := want[path]; !ok {
			diffs = append(diffs, fmt.Sprintf("%s: unexpected", path))
		}
	}
	sort.Strings(diffs)
	if len(diffs) > 5 {
		diffs = append(diffs[:5], fmt.Sprintf("and %d more", len(diffs)-5))
	}
	for _, d := range diffs {
		t.Error(d)
	}
}

// TestWalkConcurrent walks different directories of the same depth from many
// goroutines, so that each call finds the path of another goroutine resolved.
func TestWalkConcurrent(t *testing.T) {
	disk := newScatteredDisk()
	fsys := disk.open(t, disk.disk, newLRUCache[string, any](inodeCacheEntries))

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := 0; g < 16; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 3; i++ {
				dir := fmt.Sprintf("/scattered/app-%03d", 1+(g*17+i*5)%300)
				got, err := walkResult(fsys, dir)
				if err != nil {
					errs <- fmt.Errorf("walk %s: %w", dir, err)
					return
				}
				for path, g := range got {
					if w := disk.files[path]; g != w && path != dir {
						errs <- fmt.Errorf("%s: got %q, want %q", path, g, w)
						return
					}
				}
				if len(got) != 72 { // the directory, 70 .so files and config
					errs <- fmt.Errorf("walk %s saw %d paths, want 72", dir, len(got))
					return
				}
				if _, err := fs.Stat(fsys, "scattered"); err != nil {
					errs <- fmt.Errorf("stat scattered: %w", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// failingReader fails the reads from [off, end) while failures is above zero.
type failingReader struct {
	r        io.ReaderAt
	off, end int64

	mu       sync.Mutex
	failures int
}

var errReadFailed = errors.New("read failed")

func (f *failingReader) ReadAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	fail := f.failures > 0 && off < f.end && f.off < off+int64(len(p))
	if fail {
		f.failures--
	}
	f.mu.Unlock()
	if fail {
		return 0, errReadFailed
	}
	return f.r.ReadAt(p, off)
}

// TestResolveAfterReadFailure checks that a directory that failed to be listed
// is listed again by the next call, rather than kept as it was.
func TestResolveAfterReadFailure(t *testing.T) {
	ext4fs := buildSymlinkTestFS()
	// Block 5 holds the entries of subdir.
	r := &failingReader{r: ext4fs.r, off: 5 * 4096, end: 6 * 4096, failures: 1}
	ext4fs.r = io.NewSectionReader(r, 0, ext4fs.r.Size())

	if _, err := ext4fs.ReadDir("subdir"); !errors.Is(err, errReadFailed) {
		t.Fatalf("ReadDir(subdir) = %v, want %v", err, errReadFailed)
	}
	entries, err := ext4fs.ReadDir("subdir")
	if err != nil {
		t.Fatalf("ReadDir(subdir) after the failure: %v", err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if got, want := strings.Join(names, ","), "target.txt,rel_link"; got != want {
		t.Errorf("entries = %s, want %s", got, want)
	}
	assertFileContent(t, ext4fs, "subdir/target.txt", "Target content")
}

// TestReadDirReturnsCopy checks that a caller changing the entries it got does
// not change what the next call returns.
func TestReadDirReturnsCopy(t *testing.T) {
	ext4fs := buildSymlinkTestFS()
	entries, err := ext4fs.ReadDir("subdir")
	if err != nil {
		t.Fatal(err)
	}
	entries[0] = entries[1]
	_ = append(entries[:1], entries[0])

	again, err := ext4fs.ReadDir("subdir")
	if err != nil {
		t.Fatal(err)
	}
	if again[0].Name() != "target.txt" || again[1].Name() != "rel_link" {
		t.Errorf("entries = %s, %s, want target.txt, rel_link", again[0].Name(), again[1].Name())
	}
}

// TestPathErrors pins the error messages, which callers parse in their logs.
func TestPathErrors(t *testing.T) {
	tests := []struct {
		name string
		call func(*FileSystem) error
		fail bool // fail the reads of the subdir entries
		want string
	}{
		{
			name: "open in missing directory",
			call: func(f *FileSystem) error { _, err := f.Open("nonexistent/a.txt"); return err },
			want: "open nonexistent/a.txt: failed to read directory: read directory nonexistent/: file does not exist",
		},
		{
			name: "open under a file",
			call: func(f *FileSystem) error { _, err := f.Open("hello.txt/a.txt"); return err },
			want: "open hello.txt/a.txt: failed to read directory: read directory hello.txt/: hello.txt is file, directory: file does not exist",
		},
		{
			name: "open missing file",
			call: func(f *FileSystem) error { _, err := f.Open("subdir/nonexistent"); return err },
			want: "file does not exist",
		},
		{
			name: "open with read failure",
			call: func(f *FileSystem) error { _, err := f.Open("subdir/target.txt"); return err },
			fail: true,
			want: "open subdir/target.txt: failed to read directory: read directory subdir/: failed to list directory entries inode(12): failed to get directory entries: failed to read directory blocks at offset 0x5000: read failed",
		},
		{
			name: "read missing directory",
			call: func(f *FileSystem) error { _, err := f.ReadDir("subdir/nonexistent"); return err },
			want: "read directory subdir/nonexistent: file does not exist",
		},
		{
			name: "read directory with read failure",
			call: func(f *FileSystem) error { _, err := f.ReadDir("subdir"); return err },
			fail: true,
			want: "read directory subdir: failed to list directory entries inode(12): failed to get directory entries: failed to read directory blocks at offset 0x5000: read failed",
		},
		{
			name: "stat missing file",
			call: func(f *FileSystem) error { _, err := f.Stat("subdir/nonexistent"); return err },
			want: "stat subdir/nonexistent: failed to read dir info: file does not exist",
		},
		{
			name: "stat with read failure",
			call: func(f *FileSystem) error { _, err := f.Stat("subdir/target.txt"); return err },
			fail: true,
			want: "stat subdir/target.txt: failed to read dir info: failed to read dir entry: failed to list directory entries inode(12): failed to get directory entries: failed to read directory blocks at offset 0x5000: read failed",
		},
		{
			name: "lstat with read failure",
			call: func(f *FileSystem) error { _, err := f.Lstat("subdir/rel_link"); return err },
			fail: true,
			want: "lstat subdir/rel_link: failed to read dir entry: failed to list directory entries inode(12): failed to get directory entries: failed to read directory blocks at offset 0x5000: read failed",
		},
		{
			name: "read link under a file",
			call: func(f *FileSystem) error { _, err := f.ReadLink("hello.txt/a"); return err },
			want: "failed to read dir info: failed to read dir entry: hello.txt is file, directory: file does not exist",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ext4fs := buildSymlinkTestFS()
			if tt.fail {
				r := &failingReader{r: ext4fs.r, off: 5 * 4096, end: 6 * 4096, failures: 100}
				ext4fs.r = io.NewSectionReader(r, 0, ext4fs.r.Size())
			}
			err := tt.call(ext4fs)
			if err == nil {
				t.Fatal("got no error")
			}
			if err.Error() != tt.want {
				t.Errorf("error = %q\nwant    %q", err.Error(), tt.want)
			}
		})
	}
}
