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

func buildDirEntry(inode uint32, name string, flags uint8) []byte {
	nameBytes := []byte(name)
	nameLen := uint8(len(nameBytes))
	recLen := uint16(8 + len(nameBytes))
	// align to 4 bytes
	if recLen%4 != 0 {
		recLen += 4 - recLen%4
	}

	buf := make([]byte, recLen)
	binary.LittleEndian.PutUint32(buf[0:4], inode)
	binary.LittleEndian.PutUint16(buf[4:6], recLen)
	buf[6] = nameLen
	buf[7] = flags
	copy(buf[8:], nameBytes)
	return buf
}

func TestExtractDirectoryEntriesSkipsInodeZero(t *testing.T) {
	var data []byte
	data = append(data, buildDirEntry(10, "valid_file", 1)...)
	data = append(data, buildDirEntry(0, "deleted_file", 1)...)
	data = append(data, buildDirEntry(20, "another_file", 2)...)

	entries, err := extractDirectoryEntries(bytes.NewBuffer(data))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(entries) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(entries))
	}
	if entries[0].Name != "valid_file" {
		t.Errorf("expected first entry 'valid_file', got %q", entries[0].Name)
	}
	if entries[1].Name != "another_file" {
		t.Errorf("expected second entry 'another_file', got %q", entries[1].Name)
	}
}

func TestExtractDirectoryEntriesSkipsDotEntries(t *testing.T) {
	var data []byte
	data = append(data, buildDirEntry(2, ".", 2)...)
	data = append(data, buildDirEntry(2, "..", 2)...)
	data = append(data, buildDirEntry(11, "real", 1)...)

	entries, err := extractDirectoryEntries(bytes.NewBuffer(data))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	if entries[0].Name != "real" {
		t.Errorf("expected 'real', got %q", entries[0].Name)
	}
}

func TestExtractDirectoryEntriesSkipsChecksumTail(t *testing.T) {
	// Checksum tail entries have inode=0 and file_type=0xDE; skipped by inode==0 guard
	var data []byte
	data = append(data, buildDirEntry(5, "keep", 1)...)
	data = append(data, buildDirEntry(0, "csum", 0xDE)...)

	entries, err := extractDirectoryEntries(bytes.NewBuffer(data))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	if entries[0].Name != "keep" {
		t.Errorf("expected 'keep', got %q", entries[0].Name)
	}
}

func TestExtractDirectoryEntriesKeepsUnknownFileType(t *testing.T) {
	// file_type=0 (EXT4_FT_UNKNOWN) is valid on filesystems without FEATURE_INCOMPAT_FILETYPE
	var data []byte
	data = append(data, buildDirEntry(5, "known", 1)...)
	data = append(data, buildDirEntry(7, "unknown_type", 0)...)

	entries, err := extractDirectoryEntries(bytes.NewBuffer(data))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(entries) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(entries))
	}
	if entries[0].Name != "known" {
		t.Errorf("expected 'known', got %q", entries[0].Name)
	}
	if entries[1].Name != "unknown_type" {
		t.Errorf("expected 'unknown_type', got %q", entries[1].Name)
	}
}

func TestParseDxBlockNumbers(t *testing.T) {
	tests := []struct {
		name   string
		count  uint16
		data   []byte
		expect []uint32
	}{
		{
			name:  "single entry (header only)",
			count: 1,
			data: func() []byte {
				b := make([]byte, 4)
				binary.LittleEndian.PutUint32(b, 5)
				return b
			}(),
			expect: []uint32{5},
		},
		{
			name:  "three entries",
			count: 3,
			data: func() []byte {
				// block0(4) + entry1(hash:4+block:4) + entry2(hash:4+block:4)
				b := make([]byte, 4+8+8)
				binary.LittleEndian.PutUint32(b[0:], 10)   // block0
				binary.LittleEndian.PutUint32(b[4:], 100)  // hash1
				binary.LittleEndian.PutUint32(b[8:], 20)   // block1
				binary.LittleEndian.PutUint32(b[12:], 200) // hash2
				binary.LittleEndian.PutUint32(b[16:], 30)  // block2
				return b
			}(),
			expect: []uint32{10, 20, 30},
		},
		{
			name:   "empty data",
			count:  1,
			data:   []byte{},
			expect: []uint32{},
		},
		{
			name:   "count zero",
			count:  0,
			data:   make([]byte, 32),
			expect: []uint32{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseDxBlockNumbers(tt.data, tt.count)
			if len(got) != len(tt.expect) {
				t.Fatalf("expected %d blocks, got %d", len(tt.expect), len(got))
			}
			for i := range tt.expect {
				if got[i] != tt.expect[i] {
					t.Errorf("block[%d] = %d, want %d", i, got[i], tt.expect[i])
				}
			}
		})
	}
}

// buildHTreeRootBlock constructs an HTree root block with the given parameters.
func buildHTreeRootBlock(blockSize int, indirectLevels uint8, leafBlocks []uint32) []byte {
	block := make([]byte, blockSize)

	// dot entry: inode=2, rec_len=12, name_len=1, file_type=2
	binary.LittleEndian.PutUint32(block[0x00:], 2)
	binary.LittleEndian.PutUint16(block[0x04:], 12)
	block[0x06] = 1
	block[0x07] = 2
	block[0x08] = '.'

	// dotdot entry: inode=2, rec_len=blockSize-12, name_len=2, file_type=2
	binary.LittleEndian.PutUint32(block[0x0C:], 2)
	binary.LittleEndian.PutUint16(block[0x10:], uint16(blockSize-12))
	block[0x12] = 2
	block[0x13] = 2
	block[0x14] = '.'
	block[0x15] = '.'

	// dx_root_info at 0x18
	binary.LittleEndian.PutUint32(block[0x18:], 0) // reserved_zero
	block[0x1C] = 1                                // hash_version
	block[0x1D] = 8                                // info_length
	block[0x1E] = indirectLevels
	block[0x1F] = 0

	// DxCountLimit at 0x20
	count := uint16(len(leafBlocks))
	binary.LittleEndian.PutUint16(block[0x20:], 100) // limit
	binary.LittleEndian.PutUint16(block[0x22:], count)

	// dx_entries starting at 0x24
	// header entry: block0
	if len(leafBlocks) > 0 {
		binary.LittleEndian.PutUint32(block[0x24:], leafBlocks[0])
	}
	// remaining entries: hash + block
	for i := 1; i < len(leafBlocks); i++ {
		off := 0x28 + (i-1)*8
		binary.LittleEndian.PutUint32(block[off:], uint32(i*0x1000)) // hash
		binary.LittleEndian.PutUint32(block[off+4:], leafBlocks[i])  // block
	}

	return block
}

// buildHTreeInternalNode constructs an HTree internal node block.
func buildHTreeInternalNode(blockSize int, childBlocks []uint32) []byte {
	block := make([]byte, blockSize)

	// fake dirent: inode=0, rec_len=blockSize, name_len=0, file_type=0
	binary.LittleEndian.PutUint32(block[0x00:], 0)
	binary.LittleEndian.PutUint16(block[0x04:], uint16(blockSize))
	block[0x06] = 0
	block[0x07] = 0

	// DxCountLimit at 0x08
	count := uint16(len(childBlocks))
	binary.LittleEndian.PutUint16(block[0x08:], 100) // limit
	binary.LittleEndian.PutUint16(block[0x0A:], count)

	// dx_entries starting at 0x0C
	if len(childBlocks) > 0 {
		binary.LittleEndian.PutUint32(block[0x0C:], childBlocks[0])
	}
	for i := 1; i < len(childBlocks); i++ {
		off := 0x10 + (i-1)*8
		binary.LittleEndian.PutUint32(block[off:], uint32(i*0x1000)) // hash
		binary.LittleEndian.PutUint32(block[off+4:], childBlocks[i]) // block
	}

	return block
}

func TestListEntriesHTreeDirect(t *testing.T) {
	const blockSize = 4096

	// Physical layout:
	// Block 4: HTree root (logical dir block 0)
	// Block 5: Leaf block (logical dir block 1) with entries
	// Block 6: Leaf block (logical dir block 2) with entries

	totalSize := 7 * blockSize
	image := make([]byte, totalSize)

	// HTree root at physical block 4 - points to leaf blocks 1 and 2
	rootBlock := buildHTreeRootBlock(blockSize, 0, []uint32{1, 2})
	copy(image[4*blockSize:], rootBlock)

	// Leaf block at physical block 5 (logical dir block 1)
	var leaf1Data []byte
	leaf1Data = append(leaf1Data, buildDirEntry(100, "hello.txt", 1)...)
	leaf1Data = append(leaf1Data, buildDirEntry(101, "world.txt", 1)...)
	copy(image[5*blockSize:], leaf1Data)

	// Leaf block at physical block 6 (logical dir block 2)
	var leaf2Data []byte
	leaf2Data = append(leaf2Data, buildDirEntry(102, "foo.txt", 1)...)
	copy(image[6*blockSize:], leaf2Data)

	// Build inode with extent tree: 3 logical blocks starting at physical block 4
	rootInode := &Inode{
		Mode:   0x4000 | 0755,
		Flags:  INDEX_FL | EXTENTS_FL,
		SizeLo: 3 * uint32(blockSize),
	}
	var extBuf bytes.Buffer
	binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{
		Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0,
	})
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 0, Len: 3, StartHi: 0, StartLo: 4,
	})
	copy(rootInode.BlockOrExtents[:], extBuf.Bytes())

	// Construct FileSystem directly
	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	ext4fs := &FileSystem{
		r:     sr,
		sb:    Superblock{LogBlockSize: 2}, // blockSize = 4096
		cache: &mockCache[string, any]{},
	}

	entries, err := ext4fs.listEntriesHTree(rootInode)
	if err != nil {
		t.Fatalf("listEntriesHTree failed: %v", err)
	}

	if len(entries) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(entries))
	}

	names := map[string]bool{}
	for _, e := range entries {
		names[e.Name] = true
	}
	for _, expected := range []string{"hello.txt", "world.txt", "foo.txt"} {
		if !names[expected] {
			t.Errorf("expected %q in entries", expected)
		}
	}
}

func TestListEntriesHTreeWithInternalNodes(t *testing.T) {
	const blockSize = 4096

	// Physical layout:
	// Block 4: HTree root (logical dir block 0), indirect_levels=1
	//   -> points to internal nodes at logical blocks 1 and 2
	// Block 5: Internal node (logical dir block 1) -> leaf blocks 3, 4
	// Block 6: Internal node (logical dir block 2) -> leaf block 5
	// Block 7: Leaf block (logical dir block 3)
	// Block 8: Leaf block (logical dir block 4)
	// Block 9: Leaf block (logical dir block 5)

	totalSize := 10 * blockSize
	image := make([]byte, totalSize)

	// HTree root at physical block 4, indirect_levels=1
	rootBlock := buildHTreeRootBlock(blockSize, 1, []uint32{1, 2})
	copy(image[4*blockSize:], rootBlock)

	// Internal node at physical block 5 (logical block 1) -> leaf blocks 3 and 4
	internalNode1 := buildHTreeInternalNode(blockSize, []uint32{3, 4})
	copy(image[5*blockSize:], internalNode1)

	// Internal node at physical block 6 (logical block 2) -> leaf block 5
	internalNode2 := buildHTreeInternalNode(blockSize, []uint32{5})
	copy(image[6*blockSize:], internalNode2)

	// Leaf blocks
	var leaf3 []byte
	leaf3 = append(leaf3, buildDirEntry(10, "aaa", 1)...)
	copy(image[7*blockSize:], leaf3)

	var leaf4 []byte
	leaf4 = append(leaf4, buildDirEntry(11, "bbb", 1)...)
	copy(image[8*blockSize:], leaf4)

	var leaf5 []byte
	leaf5 = append(leaf5, buildDirEntry(12, "ccc", 1)...)
	copy(image[9*blockSize:], leaf5)

	// Build inode: 6 logical blocks starting at physical block 4
	rootInode := &Inode{
		Mode:   0x4000 | 0755,
		Flags:  INDEX_FL | EXTENTS_FL,
		SizeLo: 6 * uint32(blockSize),
	}
	var extBuf bytes.Buffer
	binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{
		Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0,
	})
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 0, Len: 6, StartHi: 0, StartLo: 4,
	})
	copy(rootInode.BlockOrExtents[:], extBuf.Bytes())

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	ext4fs := &FileSystem{
		r:     sr,
		sb:    Superblock{LogBlockSize: 2},
		cache: &mockCache[string, any]{},
	}

	entries, err := ext4fs.listEntriesHTree(rootInode)
	if err != nil {
		t.Fatalf("listEntriesHTree failed: %v", err)
	}

	if len(entries) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(entries))
	}

	names := map[string]bool{}
	for _, e := range entries {
		names[e.Name] = true
	}
	for _, expected := range []string{"aaa", "bbb", "ccc"} {
		if !names[expected] {
			t.Errorf("expected %q in entries", expected)
		}
	}
}

func TestListEntriesHTreeBlockAddressing(t *testing.T) {
	const blockSize = 4096

	// Physical layout (same as TestListEntriesHTreeDirect but using block addressing):
	// Block 4: HTree root (logical dir block 0)
	// Block 5: Leaf block (logical dir block 1)

	totalSize := 6 * blockSize
	image := make([]byte, totalSize)

	rootBlock := buildHTreeRootBlock(blockSize, 0, []uint32{1})
	copy(image[4*blockSize:], rootBlock)

	var leafData []byte
	leafData = append(leafData, buildDirEntry(100, "block_file", 1)...)
	copy(image[5*blockSize:], leafData)

	// Build inode with block addressing (no EXTENTS_FL)
	rootInode := &Inode{
		Mode:   0x4000 | 0755,
		Flags:  INDEX_FL, // no EXTENTS_FL
		SizeLo: 2 * uint32(blockSize),
	}
	// BlockAddressing: direct blocks [0]=4, [1]=5
	ba := BlockAddressing{}
	ba.DirectBlock[0] = 4
	ba.DirectBlock[1] = 5
	var baBuf bytes.Buffer
	binary.Write(&baBuf, binary.LittleEndian, &ba)
	copy(rootInode.BlockOrExtents[:], baBuf.Bytes())

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	ext4fs := &FileSystem{
		r:     sr,
		sb:    Superblock{LogBlockSize: 2},
		cache: &mockCache[string, any]{},
	}

	entries, err := ext4fs.listEntriesHTree(rootInode)
	if err != nil {
		t.Fatalf("listEntriesHTree failed: %v", err)
	}

	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	if entries[0].Name != "block_file" {
		t.Errorf("expected 'block_file', got %q", entries[0].Name)
	}
}

func TestListEntriesHTreeRootBlockReadFailure(t *testing.T) {
	// Image too small: ReadAt will fail when trying to read the root block
	smallImage := make([]byte, 16)
	sr := io.NewSectionReader(bytes.NewReader(smallImage), 0, 16)
	ext4fs := &FileSystem{
		r:     sr,
		sb:    Superblock{LogBlockSize: 2}, // 4096 byte blocks
		cache: &mockCache[string, any]{},
	}

	rootInode := &Inode{
		Mode:   0x4000 | 0755,
		Flags:  INDEX_FL | EXTENTS_FL,
		SizeLo: uint32(4096),
	}
	var extBuf bytes.Buffer
	binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{
		Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0,
	})
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 0, Len: 1, StartHi: 0, StartLo: 0,
	})
	copy(rootInode.BlockOrExtents[:], extBuf.Bytes())

	_, err := ext4fs.listEntriesHTree(rootInode)
	if err == nil {
		t.Fatal("expected error for root block read failure, got nil")
	}
}

func TestCollectLeafBlocksInternalNodeCountZero(t *testing.T) {
	const blockSize = 4096

	totalSize := 6 * blockSize
	image := make([]byte, totalSize)

	// Root block at physical block 4, indirect_levels=1, points to internal node at logical block 1
	rootBlock := buildHTreeRootBlock(blockSize, 1, []uint32{1})
	copy(image[4*blockSize:], rootBlock)

	// Internal node at physical block 5 (logical block 1): all zeros.
	// DxCountLimit.Count=0, so no child blocks are returned.

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	ext4fs := &FileSystem{
		r:     sr,
		sb:    Superblock{LogBlockSize: 2},
		cache: &mockCache[string, any]{},
	}

	rootInode := &Inode{
		Mode:   0x4000 | 0755,
		Flags:  INDEX_FL | EXTENTS_FL,
		SizeLo: 2 * uint32(blockSize),
	}
	var extBuf bytes.Buffer
	binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{
		Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0,
	})
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 0, Len: 2, StartHi: 0, StartLo: 4,
	})
	copy(rootInode.BlockOrExtents[:], extBuf.Bytes())

	entries, err := ext4fs.listEntriesHTree(rootInode)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("expected 0 entries from empty internal node, got %d", len(entries))
	}
}

func TestReadLogicalBlockMissingBlock(t *testing.T) {
	const blockSize = 4096

	image := make([]byte, blockSize)
	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(blockSize))
	ext4fs := &FileSystem{
		r:     sr,
		sb:    Superblock{LogBlockSize: 2},
		cache: &mockCache[string, any]{},
	}

	blockMap := map[uint32]int64{
		0: 0,
	}

	// Read existing block - should succeed
	_, err := ext4fs.readLogicalBlock(blockMap, 0)
	if err != nil {
		t.Fatalf("unexpected error reading existing block: %v", err)
	}

	// Read missing block - should fail
	_, err = ext4fs.readLogicalBlock(blockMap, 99)
	if err == nil {
		t.Fatal("expected error for missing logical block, got nil")
	}
}

func TestParseDxBlockNumbersTruncatedData(t *testing.T) {
	// count=3 but data only has room for header entry + 1 regular entry (not 2)
	data := make([]byte, 4+8)                    // block0(4) + entry1(8), missing entry2
	binary.LittleEndian.PutUint32(data[0:], 10)  // block0
	binary.LittleEndian.PutUint32(data[4:], 100) // hash1
	binary.LittleEndian.PutUint32(data[8:], 20)  // block1

	got := parseDxBlockNumbers(data, 3)
	// Should get 2 blocks (10, 20) since entry2 data is missing
	if len(got) != 2 {
		t.Fatalf("expected 2 blocks from truncated data, got %d", len(got))
	}
	if got[0] != 10 || got[1] != 20 {
		t.Errorf("expected [10, 20], got %v", got)
	}
}

func TestDxCountLimitParsing(t *testing.T) {
	data := make([]byte, 4)
	binary.LittleEndian.PutUint16(data[0:], 200) // limit at offset 0
	binary.LittleEndian.PutUint16(data[2:], 5)   // count at offset 2

	var cl DxCountLimit
	if err := binary.Read(bytes.NewReader(data), binary.LittleEndian, &cl); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cl.Limit != 200 {
		t.Errorf("Limit = %d, want 200", cl.Limit)
	}
	if cl.Count != 5 {
		t.Errorf("Count = %d, want 5", cl.Count)
	}
}

func TestListEntriesHTreeCountExceedsLimit(t *testing.T) {
	const blockSize = 4096

	totalSize := 5 * blockSize
	image := make([]byte, totalSize)

	// Build root block with count > limit (corrupted)
	block := make([]byte, blockSize)
	// dot entry
	binary.LittleEndian.PutUint32(block[0x00:], 2)
	binary.LittleEndian.PutUint16(block[0x04:], 12)
	block[0x06] = 1
	block[0x07] = 2
	block[0x08] = '.'
	// dotdot entry
	binary.LittleEndian.PutUint32(block[0x0C:], 2)
	binary.LittleEndian.PutUint16(block[0x10:], uint16(blockSize-12))
	block[0x12] = 2
	block[0x13] = 2
	block[0x14] = '.'
	block[0x15] = '.'
	// dx_root_info
	block[0x1E] = 0 // indirect_levels
	// DxCountLimit: limit=2, count=10 (count > limit)
	binary.LittleEndian.PutUint16(block[0x20:], 2)
	binary.LittleEndian.PutUint16(block[0x22:], 10)

	copy(image[4*blockSize:], block)

	rootInode := &Inode{
		Mode:   0x4000 | 0755,
		Flags:  INDEX_FL | EXTENTS_FL,
		SizeLo: uint32(blockSize),
	}
	var extBuf bytes.Buffer
	binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{
		Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0,
	})
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 0, Len: 1, StartHi: 0, StartLo: 4,
	})
	copy(rootInode.BlockOrExtents[:], extBuf.Bytes())

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	ext4fs := &FileSystem{
		r:     sr,
		sb:    Superblock{LogBlockSize: 2},
		cache: &mockCache[string, any]{},
	}

	_, err := ext4fs.listEntriesHTree(rootInode)
	if err == nil {
		t.Fatal("expected error for count > limit, got nil")
	}
}

func TestListEntriesHTreeInternalNodeCountExceedsLimit(t *testing.T) {
	const blockSize = 4096

	// Root (indirect_levels=1) -> internal node with count > limit
	totalSize := 6 * blockSize
	image := make([]byte, totalSize)

	rootBlock := buildHTreeRootBlock(blockSize, 1, []uint32{1})
	copy(image[4*blockSize:], rootBlock)

	// Internal node at physical block 5: limit=2, count=10 (corrupted)
	node := make([]byte, blockSize)
	binary.LittleEndian.PutUint32(node[0x00:], 0)
	binary.LittleEndian.PutUint16(node[0x04:], uint16(blockSize))
	binary.LittleEndian.PutUint16(node[0x08:], 2)  // limit
	binary.LittleEndian.PutUint16(node[0x0A:], 10) // count > limit
	copy(image[5*blockSize:], node)

	rootInode := &Inode{Mode: 0x4000 | 0755, Flags: INDEX_FL | EXTENTS_FL, SizeLo: 2 * uint32(blockSize)}
	var extBuf bytes.Buffer
	binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0})
	binary.Write(&extBuf, binary.LittleEndian, &Extent{Block: 0, Len: 2, StartHi: 0, StartLo: 4})
	copy(rootInode.BlockOrExtents[:], extBuf.Bytes())

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	ext4fs := &FileSystem{r: sr, sb: Superblock{LogBlockSize: 2}, cache: &mockCache[string, any]{}}

	_, err := ext4fs.listEntriesHTree(rootInode)
	if err == nil {
		t.Fatal("expected error for internal node count > limit, got nil")
	}
}

func TestListEntriesHTreeIndirectLevelsTooHigh(t *testing.T) {
	const blockSize = 4096

	// Without LARGEDIR: max is 2, so levels=3 should be rejected
	t.Run("without LARGEDIR", func(t *testing.T) {
		totalSize := 5 * blockSize
		image := make([]byte, totalSize)
		copy(image[4*blockSize:], buildHTreeRootBlock(blockSize, 3, []uint32{1}))

		rootInode := &Inode{Mode: 0x4000 | 0755, Flags: INDEX_FL | EXTENTS_FL, SizeLo: uint32(blockSize)}
		var extBuf bytes.Buffer
		binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0})
		binary.Write(&extBuf, binary.LittleEndian, &Extent{Block: 0, Len: 1, StartHi: 0, StartLo: 4})
		copy(rootInode.BlockOrExtents[:], extBuf.Bytes())

		sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
		ext4fs := &FileSystem{r: sr, sb: Superblock{LogBlockSize: 2}, cache: &mockCache[string, any]{}}

		_, err := ext4fs.listEntriesHTree(rootInode)
		if err == nil {
			t.Fatal("expected error for indirect_levels=3 without LARGEDIR")
		}
	})

	// With LARGEDIR: max is 3, so levels=4 should be rejected
	t.Run("with LARGEDIR", func(t *testing.T) {
		totalSize := 5 * blockSize
		image := make([]byte, totalSize)
		copy(image[4*blockSize:], buildHTreeRootBlock(blockSize, 4, []uint32{1}))

		rootInode := &Inode{Mode: 0x4000 | 0755, Flags: INDEX_FL | EXTENTS_FL, SizeLo: uint32(blockSize)}
		var extBuf bytes.Buffer
		binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0})
		binary.Write(&extBuf, binary.LittleEndian, &Extent{Block: 0, Len: 1, StartHi: 0, StartLo: 4})
		copy(rootInode.BlockOrExtents[:], extBuf.Bytes())

		sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
		sb := Superblock{LogBlockSize: 2, FeatureIncompat: FEATURE_INCOMPAT_LARGEDIR}
		ext4fs := &FileSystem{r: sr, sb: sb, cache: &mockCache[string, any]{}}

		_, err := ext4fs.listEntriesHTree(rootInode)
		if err == nil {
			t.Fatal("expected error for indirect_levels=4 with LARGEDIR")
		}
	})
}

func TestExtractDirectoryEntriesRecLenUnderflow(t *testing.T) {
	// Build an entry where RecLen < NameLen + 8 (corrupted)
	buf := make([]byte, 20)
	binary.LittleEndian.PutUint32(buf[0:], 1) // inode
	binary.LittleEndian.PutUint16(buf[4:], 5) // rec_len=5, but name_len=10 → 10+8=18 > 5
	buf[6] = 10                               // name_len=10
	buf[7] = 1                                // flags
	copy(buf[8:], []byte("abcdefghij"))       // name (10 bytes, extends beyond rec_len)

	entries, err := extractDirectoryEntries(bytes.NewBuffer(buf))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Should stop parsing at corrupted entry, returning no entries
	if len(entries) != 0 {
		t.Errorf("expected 0 entries from corrupted RecLen, got %d", len(entries))
	}
}

func TestExtractDirectoryEntriesRecLenOverflow(t *testing.T) {
	// Build a valid entry followed by an entry whose RecLen exceeds remaining buffer.
	// The first entry should be returned; the second should cause parsing to stop.
	first := buildDirEntry(10, "hello", 1)            // valid entry
	second := make([]byte, 12)                        // entry with oversized RecLen
	binary.LittleEndian.PutUint32(second[0:], 20)     // inode=20
	binary.LittleEndian.PutUint16(second[4:], 0xFFFF) // rec_len=65535 (way beyond buffer)
	second[6] = 3                                     // name_len=3
	second[7] = 1                                     // flags
	copy(second[8:], []byte("foo"))

	buf := append(first, second...)
	entries, err := extractDirectoryEntries(bytes.NewBuffer(buf))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("expected 1 entry (first valid), got %d", len(entries))
	}
	if len(entries) > 0 && entries[0].Name != "hello" {
		t.Errorf("expected first entry name 'hello', got %q", entries[0].Name)
	}
}

func TestListEntriesDispatchesToHTree(t *testing.T) {
	const blockSize = 4096

	// Physical layout:
	// Block 2: inode table
	// Block 4: HTree root (logical dir block 0)
	// Block 5: Leaf block (logical dir block 1)

	totalSize := 6 * blockSize
	image := make([]byte, totalSize)

	rootBlock := buildHTreeRootBlock(blockSize, 0, []uint32{1})
	copy(image[4*blockSize:], rootBlock)

	var leafData []byte
	leafData = append(leafData, buildDirEntry(100, "dispatched", 1)...)
	copy(image[5*blockSize:], leafData)

	// Build root inode (inode 2) at inode table block 2, index 1
	rootInode := Inode{
		Mode:   0x4000 | 0755,
		Flags:  INDEX_FL | EXTENTS_FL,
		SizeLo: 2 * uint32(blockSize),
	}
	var extBuf bytes.Buffer
	binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{
		Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0,
	})
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 0, Len: 2, StartHi: 0, StartLo: 4,
	})
	copy(rootInode.BlockOrExtents[:], extBuf.Bytes())

	// Write inode to inode table: block 2, index 1 (inode 2 = index 1)
	var inodeBuf bytes.Buffer
	binary.Write(&inodeBuf, binary.LittleEndian, &rootInode)
	copy(image[2*blockSize+256:], inodeBuf.Bytes())

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	ext4fs := &FileSystem{
		r:  sr,
		sb: Superblock{LogBlockSize: 2, InodePerGroup: 64, InodeSize: 256},
		gds: []GroupDescriptor{
			{GroupDescriptor32: GroupDescriptor32{InodeTableLo: 2}},
		},
		cache: &mockCache[string, any]{},
	}

	// Call listEntries (not listEntriesHTree) to verify dispatch
	entries, err := ext4fs.listEntries(rootInodeNumber)
	if err != nil {
		t.Fatalf("listEntries failed: %v", err)
	}

	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	if entries[0].Name != "dispatched" {
		t.Errorf("expected 'dispatched', got %q", entries[0].Name)
	}
}

// --- GetBlockAddresses sparse tests ---

// buildBlockAddressingInode creates an Inode with block addressing (no EXTENTS_FL)
// and the given file size.
func buildBlockAddressingInode(directBlocks [12]uint32, singleIndirect, doubleIndirect, tripleIndirect uint32, fileSize int64) *Inode {
	inode := &Inode{
		Mode:     0x8000 | 0644,
		SizeLo:   uint32(fileSize),
		SizeHigh: uint32(fileSize >> 32),
	}
	ba := BlockAddressing{
		DirectBlock:         directBlocks,
		SingleIndirectBlock: singleIndirect,
		DoubleIndirectBlock: doubleIndirect,
		TripleIndirectBlock: tripleIndirect,
	}
	var buf bytes.Buffer
	binary.Write(&buf, binary.LittleEndian, &ba)
	copy(inode.BlockOrExtents[:], buf.Bytes())
	return inode
}

func TestGetBlockAddressesSparseDirectBlocks(t *testing.T) {
	const blockSize = 4096

	// Direct blocks: [5, 0, 7] — block 1 is a hole
	directBlocks := [12]uint32{5, 0, 7}
	inode := buildBlockAddressingInode(directBlocks, 0, 0, 0, 3*blockSize)

	image := make([]byte, 8*blockSize)
	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(len(image)))
	ext4fs := &FileSystem{r: sr, sb: Superblock{LogBlockSize: 2}, cache: &mockCache[string, any]{}}

	addrs, err := inode.GetBlockAddresses(ext4fs)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(addrs) != 3 {
		t.Fatalf("expected 3 addresses, got %d", len(addrs))
	}
	if addrs[0] != 5 {
		t.Errorf("addrs[0] = %d, want 5", addrs[0])
	}
	if addrs[1] != 0 {
		t.Errorf("addrs[1] = %d, want 0 (hole)", addrs[1])
	}
	if addrs[2] != 7 {
		t.Errorf("addrs[2] = %d, want 7", addrs[2])
	}
}

func TestGetBlockAddressesSparseIndirectBlock(t *testing.T) {
	const blockSize = 4096

	// 12 direct blocks + 3 blocks via single indirect (with a hole at index 1)
	totalBlocks := int64(15)
	image := make([]byte, 20*blockSize)

	// Single indirect block at physical block 16
	// Contains: [100, 0, 200] — middle entry is a hole
	indirectBlock := make([]byte, blockSize)
	binary.LittleEndian.PutUint32(indirectBlock[0:], 100)
	binary.LittleEndian.PutUint32(indirectBlock[4:], 0) // hole
	binary.LittleEndian.PutUint32(indirectBlock[8:], 200)
	copy(image[16*blockSize:], indirectBlock)

	directBlocks := [12]uint32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	inode := buildBlockAddressingInode(directBlocks, 16, 0, 0, totalBlocks*blockSize)

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(len(image)))
	ext4fs := &FileSystem{r: sr, sb: Superblock{LogBlockSize: 2}, cache: &mockCache[string, any]{}}

	addrs, err := inode.GetBlockAddresses(ext4fs)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if int64(len(addrs)) != totalBlocks {
		t.Fatalf("expected %d addresses, got %d", totalBlocks, len(addrs))
	}

	// Check direct blocks [0-11]
	for i := 0; i < 12; i++ {
		if addrs[i] != uint32(i+1) {
			t.Errorf("addrs[%d] = %d, want %d", i, addrs[i], i+1)
		}
	}
	// Check indirect blocks [12-14]
	if addrs[12] != 100 {
		t.Errorf("addrs[12] = %d, want 100", addrs[12])
	}
	if addrs[13] != 0 {
		t.Errorf("addrs[13] = %d, want 0 (hole)", addrs[13])
	}
	if addrs[14] != 200 {
		t.Errorf("addrs[14] = %d, want 200", addrs[14])
	}
}

func TestGetBlockAddressesNullIndirectPointers(t *testing.T) {
	const blockSize = 4096

	// 14 blocks total: 12 direct + 2 more needed, but SingleIndirectBlock=0 (null pointer).
	// The null pointer path should emit zeros for the remaining 2 blocks.
	totalBlocks := int64(14)
	directBlocks := [12]uint32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	inode := buildBlockAddressingInode(directBlocks, 0, 0, 0, totalBlocks*blockSize)

	image := make([]byte, blockSize)
	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(len(image)))
	ext4fs := &FileSystem{r: sr, sb: Superblock{LogBlockSize: 2}, cache: &mockCache[string, any]{}}

	addrs, err := inode.GetBlockAddresses(ext4fs)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if int64(len(addrs)) != totalBlocks {
		t.Fatalf("expected %d addresses, got %d", totalBlocks, len(addrs))
	}

	// Direct blocks [0-11] should have real addresses
	for i := 0; i < 12; i++ {
		if addrs[i] != uint32(i+1) {
			t.Errorf("addrs[%d] = %d, want %d", i, addrs[i], i+1)
		}
	}
	// Blocks [12-13] should be zero (null indirect pointer)
	if addrs[12] != 0 {
		t.Errorf("addrs[12] = %d, want 0 (null indirect pointer)", addrs[12])
	}
	if addrs[13] != 0 {
		t.Errorf("addrs[13] = %d, want 0 (null indirect pointer)", addrs[13])
	}
}

// --- buildDirectoryBlockMap zero-skip test ---

func TestBuildDirectoryBlockMapSkipsZero(t *testing.T) {
	const blockSize = 4096

	// Direct blocks: [4, 0, 6] — block 1 is a hole
	directBlocks := [12]uint32{4, 0, 6}
	inode := buildBlockAddressingInode(directBlocks, 0, 0, 0, 3*blockSize)
	// Override mode to directory
	inode.Mode = 0x4000 | 0755

	image := make([]byte, 8*blockSize)
	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(len(image)))
	ext4fs := &FileSystem{r: sr, sb: Superblock{LogBlockSize: 2}, cache: &mockCache[string, any]{}}

	m, err := ext4fs.buildDirectoryBlockMap(inode)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Block 0 -> offset 4*4096
	if offset, ok := m[0]; !ok || offset != 4*blockSize {
		t.Errorf("block 0: got offset=%d ok=%v, want %d", offset, ok, 4*blockSize)
	}
	// Block 1 should NOT be in the map (hole)
	if _, ok := m[1]; ok {
		t.Errorf("block 1 should not be in map (hole)")
	}
	// Block 2 -> offset 6*4096
	if offset, ok := m[2]; !ok || offset != 6*blockSize {
		t.Errorf("block 2: got offset=%d ok=%v, want %d", offset, ok, 6*blockSize)
	}
}

func TestBuildDirectoryBlockMapExtents(t *testing.T) {
	const blockSize = 4096

	// Inode with EXTENTS_FL: two extents
	// Extent 1: logical blocks 0-1 at physical blocks 10-11
	// Extent 2: logical block 2 at physical block 20
	inode := &Inode{
		Mode:   0x4000 | 0755,
		Flags:  EXTENTS_FL,
		SizeLo: 3 * uint32(blockSize),
	}
	var extBuf bytes.Buffer
	binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{
		Magic: 0xF30A, Entries: 2, Max: 4, Depth: 0,
	})
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 0, Len: 2, StartHi: 0, StartLo: 10,
	})
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 2, Len: 1, StartHi: 0, StartLo: 20,
	})
	copy(inode.BlockOrExtents[:], extBuf.Bytes())

	image := make([]byte, 25*blockSize)
	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(len(image)))
	ext4fs := &FileSystem{r: sr, sb: Superblock{LogBlockSize: 2}, cache: &mockCache[string, any]{}}

	m, err := ext4fs.buildDirectoryBlockMap(inode)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Logical block 0 -> physical block 10 -> offset 10*4096
	if offset, ok := m[0]; !ok || offset != 10*blockSize {
		t.Errorf("block 0: got offset=%d ok=%v, want %d", offset, ok, 10*blockSize)
	}
	// Logical block 1 -> physical block 11 -> offset 11*4096
	if offset, ok := m[1]; !ok || offset != 11*blockSize {
		t.Errorf("block 1: got offset=%d ok=%v, want %d", offset, ok, 11*blockSize)
	}
	// Logical block 2 -> physical block 20 -> offset 20*4096
	if offset, ok := m[2]; !ok || offset != 20*blockSize {
		t.Errorf("block 2: got offset=%d ok=%v, want %d", offset, ok, 20*blockSize)
	}

	if len(m) != 3 {
		t.Errorf("expected 3 entries in block map, got %d", len(m))
	}
}

func TestBuildDirectoryBlockMapRejectsUninitializedExtent(t *testing.T) {
	const blockSize = 4096

	inode := &Inode{
		Mode:   0x4000 | 0755,
		Flags:  EXTENTS_FL,
		SizeLo: 2 * uint32(blockSize),
	}
	var extBuf bytes.Buffer
	binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{
		Magic: 0xF30A, Entries: 2, Max: 4, Depth: 0,
	})
	// Extent 1: initialized
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 0, Len: 1, StartHi: 0, StartLo: 10,
	})
	// Extent 2: uninitialized (bit 15 set)
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 1, Len: 0x8001, StartHi: 0, StartLo: 20,
	})
	copy(inode.BlockOrExtents[:], extBuf.Bytes())

	image := make([]byte, 25*blockSize)
	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(len(image)))
	ext4fs := &FileSystem{r: sr, sb: Superblock{LogBlockSize: 2}, cache: &mockCache[string, any]{}}

	_, err := ext4fs.buildDirectoryBlockMap(inode)
	if err == nil {
		t.Fatal("expected error for uninitialized extent in directory, got nil")
	}
	if !strings.Contains(err.Error(), "failed to build directory block map: uninitialized extent") {
		t.Errorf("unexpected error message: %v", err)
	}
}

// --- fileFromBlock zero-skip test ---

func TestFileFromBlockSkipsZeroAddresses(t *testing.T) {
	const blockSize = 4096

	// 3 blocks: [10, 0, 12] — block 1 is a hole
	directBlocks := [12]uint32{10, 0, 12}
	inode := buildBlockAddressingInode(directBlocks, 0, 0, 0, 3*blockSize)

	image := make([]byte, 16*blockSize)

	// Write known data to block 10 and 12
	for i := range image[10*blockSize : 11*blockSize] {
		image[10*blockSize+i] = 0xAA
	}
	for i := range image[12*blockSize : 13*blockSize] {
		image[12*blockSize+i] = 0xCC
	}

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(len(image)))
	ext4fs := &FileSystem{r: sr, sb: Superblock{LogBlockSize: 2}, cache: &mockCache[string, any]{}}

	fi := FileInfo{
		name:  "sparse.bin",
		inode: inode,
	}
	f, err := ext4fs.fileFromBlock(fi, "sparse.bin")
	if err != nil {
		t.Fatalf("fileFromBlock failed: %v", err)
	}

	// Block 0 (physical 10) should be in table
	if _, ok := f.table[0]; !ok {
		t.Error("block 0 should be in data table")
	}
	// Block 1 (hole) should NOT be in table
	if _, ok := f.table[1]; ok {
		t.Error("block 1 (hole) should not be in data table")
	}
	// Block 2 (physical 12) should be in table
	if _, ok := f.table[2]; !ok {
		t.Error("block 2 should be in data table")
	}

	// Read block 0 — should be 0xAA
	buf := make([]byte, blockSize)
	n, err := f.Read(buf)
	if err != nil {
		t.Fatalf("Read block 0 failed: %v", err)
	}
	if n != blockSize {
		t.Fatalf("Read block 0: got %d bytes, want %d", n, blockSize)
	}
	if buf[0] != 0xAA || buf[blockSize-1] != 0xAA {
		t.Errorf("block 0 data: got %#x...%#x, want 0xAA", buf[0], buf[blockSize-1])
	}

	// Read block 1 — hole, should be zeros
	n, err = f.Read(buf)
	if err != nil {
		t.Fatalf("Read block 1 (hole) failed: %v", err)
	}
	for i, b := range buf[:n] {
		if b != 0 {
			t.Errorf("block 1 (hole) byte[%d] = %#x, want 0", i, b)
			break
		}
	}

	// Read block 2 — should be 0xCC
	n, err = f.Read(buf)
	if err != nil {
		t.Fatalf("Read block 2 failed: %v", err)
	}
	if buf[0] != 0xCC || buf[n-1] != 0xCC {
		t.Errorf("block 2 data: got %#x...%#x, want 0xCC", buf[0], buf[n-1])
	}
}

// --- File.Read partial last block test ---

func TestFileReadPartialLastBlock(t *testing.T) {
	const blockSize = 4096
	// File size = 1.5 blocks = 6144 bytes
	fileSize := int64(blockSize + blockSize/2)

	image := make([]byte, 16*blockSize)

	// Write known data to physical block 10 (full block: 0xAA)
	for i := 0; i < blockSize; i++ {
		image[10*blockSize+i] = 0xAA
	}
	// Write known data to physical block 11 (full block: 0xBB, but only half should be read)
	for i := 0; i < blockSize; i++ {
		image[11*blockSize+i] = 0xBB
	}

	directBlocks := [12]uint32{10, 11}
	inode := buildBlockAddressingInode(directBlocks, 0, 0, 0, fileSize)

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(len(image)))
	ext4fs := &FileSystem{r: sr, sb: Superblock{LogBlockSize: 2}, cache: &mockCache[string, any]{}}

	fi := FileInfo{
		name:  "partial.bin",
		inode: inode,
	}
	f, err := ext4fs.fileFromBlock(fi, "partial.bin")
	if err != nil {
		t.Fatalf("fileFromBlock failed: %v", err)
	}

	// Read entire file
	var all []byte
	buf := make([]byte, 1024)
	for {
		n, err := f.Read(buf)
		if n > 0 {
			all = append(all, buf[:n]...)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Read failed: %v", err)
		}
	}

	if int64(len(all)) != fileSize {
		t.Fatalf("total bytes read = %d, want %d", len(all), fileSize)
	}

	// First block should be 0xAA
	for i := 0; i < blockSize; i++ {
		if all[i] != 0xAA {
			t.Errorf("byte[%d] = %#x, want 0xAA", i, all[i])
			break
		}
	}

	// Second block (partial) should be 0xBB for exactly blockSize/2 bytes
	for i := blockSize; i < int(fileSize); i++ {
		if all[i] != 0xBB {
			t.Errorf("byte[%d] = %#x, want 0xBB", i, all[i])
			break
		}
	}
}

// --- listEntries non-HTree extent path ---

func TestListEntriesExtentReadAt(t *testing.T) {
	const blockSize = 4096

	// Physical layout:
	// Block 2: inode table
	// Block 4: directory block (logical block 0) with entries
	// Block 5: directory block (logical block 1) with entries

	totalSize := 6 * blockSize
	image := make([]byte, totalSize)

	// Directory entries at physical block 4
	// In real ext4, the last entry in a block has RecLen padded to fill the block.
	var block0Data []byte
	block0Data = append(block0Data, buildDirEntry(2, ".", 2)...)
	block0Data = append(block0Data, buildDirEntry(2, "..", 2)...)
	extAEntry := buildDirEntry(100, "extA", 1)
	// Pad last entry's RecLen to fill the rest of block 4
	binary.LittleEndian.PutUint16(extAEntry[4:6], uint16(blockSize-len(block0Data)))
	block0Data = append(block0Data, extAEntry...)
	copy(image[4*blockSize:], block0Data)

	// Directory entries at physical block 5
	var block1Data []byte
	block1Data = append(block1Data, buildDirEntry(101, "extB", 1)...)
	copy(image[5*blockSize:], block1Data)

	// Build root inode (inode 2) — directory with EXTENTS_FL, no INDEX_FL
	rootInode := Inode{
		Mode:   0x4000 | 0755,
		Flags:  EXTENTS_FL, // extent-based, no HTree
		SizeLo: 2 * uint32(blockSize),
	}
	var extBuf bytes.Buffer
	binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{
		Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0,
	})
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 0, Len: 2, StartHi: 0, StartLo: 4,
	})
	copy(rootInode.BlockOrExtents[:], extBuf.Bytes())

	// Write inode to inode table: block 2, index 1 (inode 2 = index 1)
	var inodeBuf bytes.Buffer
	binary.Write(&inodeBuf, binary.LittleEndian, &rootInode)
	copy(image[2*blockSize+256:], inodeBuf.Bytes())

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	ext4fs := &FileSystem{
		r:  sr,
		sb: Superblock{LogBlockSize: 2, InodePerGroup: 64, InodeSize: 256},
		gds: []GroupDescriptor{
			{GroupDescriptor32: GroupDescriptor32{InodeTableLo: 2}},
		},
		cache: &mockCache[string, any]{},
	}

	entries, err := ext4fs.listEntries(rootInodeNumber)
	if err != nil {
		t.Fatalf("listEntries failed: %v", err)
	}

	if len(entries) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(entries))
	}

	names := map[string]bool{}
	for _, e := range entries {
		names[e.Name] = true
	}
	for _, expected := range []string{"extA", "extB"} {
		if !names[expected] {
			t.Errorf("expected %q in entries", expected)
		}
	}
}

func TestListEntriesExtentRejectsUninitializedExtent(t *testing.T) {
	const blockSize = 4096

	totalSize := 6 * blockSize
	image := make([]byte, totalSize)

	// Build root inode (inode 2) with an uninitialized extent
	rootInode := Inode{
		Mode:   0x4000 | 0755,
		Flags:  EXTENTS_FL,
		SizeLo: uint32(blockSize),
	}
	var extBuf bytes.Buffer
	binary.Write(&extBuf, binary.LittleEndian, &ExtentHeader{
		Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0,
	})
	binary.Write(&extBuf, binary.LittleEndian, &Extent{
		Block: 0, Len: 0x8001, StartHi: 0, StartLo: 4, // uninitialized
	})
	copy(rootInode.BlockOrExtents[:], extBuf.Bytes())

	var inodeBuf bytes.Buffer
	binary.Write(&inodeBuf, binary.LittleEndian, &rootInode)
	copy(image[2*blockSize+256:], inodeBuf.Bytes())

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	ext4fs := &FileSystem{
		r:  sr,
		sb: Superblock{LogBlockSize: 2, InodePerGroup: 64, InodeSize: 256},
		gds: []GroupDescriptor{
			{GroupDescriptor32: GroupDescriptor32{InodeTableLo: 2}},
		},
		cache: &mockCache[string, any]{},
	}

	_, err := ext4fs.listEntries(rootInodeNumber)
	if err == nil {
		t.Fatal("expected error for uninitialized extent in directory, got nil")
	}
	if !strings.Contains(err.Error(), "failed to list directory entries: uninitialized extent") {
		t.Errorf("unexpected error message: %v", err)
	}
}

// --- listEntries non-HTree block addressing path ---

func TestListEntriesBlockAddressingReadAt(t *testing.T) {
	const blockSize = 4096

	// Physical layout:
	// Block 2: inode table
	// Block 4: directory block (logical block 0) with entries
	// Block 5: directory block (logical block 1) with entries

	totalSize := 6 * blockSize
	image := make([]byte, totalSize)

	// Directory entries at physical block 4
	var block0Data []byte
	block0Data = append(block0Data, buildDirEntry(2, ".", 2)...)
	block0Data = append(block0Data, buildDirEntry(2, "..", 2)...)
	block0Data = append(block0Data, buildDirEntry(100, "fileA", 1)...)
	copy(image[4*blockSize:], block0Data)

	// Directory entries at physical block 5
	var block1Data []byte
	block1Data = append(block1Data, buildDirEntry(101, "fileB", 1)...)
	copy(image[5*blockSize:], block1Data)

	// Build root inode (inode 2) — directory with block addressing, no EXTENTS_FL, no INDEX_FL
	rootInode := Inode{
		Mode:   0x4000 | 0755,
		Flags:  0, // no EXTENTS_FL, no INDEX_FL
		SizeLo: 2 * uint32(blockSize),
	}
	ba := BlockAddressing{}
	ba.DirectBlock[0] = 4
	ba.DirectBlock[1] = 5
	var baBuf bytes.Buffer
	binary.Write(&baBuf, binary.LittleEndian, &ba)
	copy(rootInode.BlockOrExtents[:], baBuf.Bytes())

	// Write inode to inode table: block 2, index 1 (inode 2 = index 1)
	var inodeBuf bytes.Buffer
	binary.Write(&inodeBuf, binary.LittleEndian, &rootInode)
	copy(image[2*blockSize+256:], inodeBuf.Bytes())

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	ext4fs := &FileSystem{
		r:  sr,
		sb: Superblock{LogBlockSize: 2, InodePerGroup: 64, InodeSize: 256},
		gds: []GroupDescriptor{
			{GroupDescriptor32: GroupDescriptor32{InodeTableLo: 2}},
		},
		cache: &mockCache[string, any]{},
	}

	entries, err := ext4fs.listEntries(rootInodeNumber)
	if err != nil {
		t.Fatalf("listEntries failed: %v", err)
	}

	if len(entries) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(entries))
	}

	names := map[string]bool{}
	for _, e := range entries {
		names[e.Name] = true
	}
	for _, expected := range []string{"fileA", "fileB"} {
		if !names[expected] {
			t.Errorf("expected %q in entries", expected)
		}
	}
}

func TestNewFSRejectsZeroGroupSizes(t *testing.T) {
	tests := []struct {
		name string
		sb   Superblock
	}{
		{
			name: "zero blocks per group",
			sb:   Superblock{Magic: 0xEF53, BlockCountLo: 8192, InodeCount: 16, InodePerGroup: 16},
		},
		{
			name: "zero inodes per group",
			sb:   Superblock{Magic: 0xEF53, BlockCountLo: 8192, InodeCount: 16, BlockPerGroup: 8192},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			buf.Write(make([]byte, GroupZeroPadding))
			if err := binary.Write(&buf, binary.LittleEndian, &tt.sb); err != nil {
				t.Fatal(err)
			}
			image := buf.Bytes()

			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("NewFS panicked: %v", r)
				}
			}()
			if _, err := NewFS(*io.NewSectionReader(bytes.NewReader(image), 0, int64(len(image))), nil); err == nil {
				t.Fatal("expected an error, got nil")
			}
		})
	}
}

// --- Symlink tests ---

// setExtent writes a single extent (logical block → physical block) into an inode's BlockOrExtents field.
func setExtent(inode *Inode, logicalBlock uint32, length uint16, physicalBlock uint32) {
	var buf bytes.Buffer
	binary.Write(&buf, binary.LittleEndian, &ExtentHeader{
		Magic: 0xF30A, Entries: 1, Max: 4, Depth: 0,
	})
	binary.Write(&buf, binary.LittleEndian, &Extent{
		Block: logicalBlock, Len: length, StartHi: 0, StartLo: physicalBlock,
	})
	copy(inode.BlockOrExtents[:], buf.Bytes())
}

// writeInodeToImage serializes an inode and writes it to the correct offset
// in the image, given the inode table starts at inodeTableBlock.
func writeInodeToImage(image []byte, inodeNum int, inode *Inode, inodeTableBlock, blockSize, inodeSize int) {
	var buf bytes.Buffer
	binary.Write(&buf, binary.LittleEndian, inode)
	offset := inodeTableBlock*blockSize + (inodeNum-1)*inodeSize
	copy(image[offset:], buf.Bytes())
}

// buildSymlinkTestFS builds an in-memory ext4 filesystem with symlinks for testing.
//
// Layout:
//
//	Block 2: Inode table
//	Block 4: Root directory entries
//	Block 5: "subdir" directory entries
//	Block 6: "hello.txt" content ("Hello, World!")
//	Block 7: "subdir/target.txt" content ("Target content")
//
// Inodes:
//
//	2:  root directory
//	10: "hello.txt" (regular file)
//	11: "link.txt" (symlink → "hello.txt")
//	12: "subdir" (directory)
//	13: "subdir/target.txt" (regular file)
//	14: "subdir/rel_link" (symlink → "../hello.txt")
//	15: "loop1" (symlink → "loop2")
//	16: "loop2" (symlink → "loop1")
func buildSymlinkTestFS() *FileSystem {
	const blockSize = 4096
	const inodeSize = 256

	totalSize := 8 * blockSize
	image := make([]byte, totalSize)

	// Root directory entries (block 4)
	var rootDir []byte
	rootDir = append(rootDir, buildDirEntry(10, "hello.txt", 1)...)
	rootDir = append(rootDir, buildDirEntry(11, "link.txt", 7)...)
	rootDir = append(rootDir, buildDirEntry(12, "subdir", 2)...)
	rootDir = append(rootDir, buildDirEntry(15, "loop1", 7)...)
	rootDir = append(rootDir, buildDirEntry(16, "loop2", 7)...)
	copy(image[4*blockSize:], rootDir)

	// Subdir directory entries (block 5)
	var subdirDir []byte
	subdirDir = append(subdirDir, buildDirEntry(13, "target.txt", 1)...)
	subdirDir = append(subdirDir, buildDirEntry(14, "rel_link", 7)...)
	copy(image[5*blockSize:], subdirDir)

	// File content
	copy(image[6*blockSize:], []byte("Hello, World!"))
	copy(image[7*blockSize:], []byte("Target content"))

	// Inode 2: root directory
	rootInode := &Inode{Mode: 0x4000 | 0755, Flags: EXTENTS_FL, SizeLo: uint32(blockSize)}
	setExtent(rootInode, 0, 1, 4)
	writeInodeToImage(image, 2, rootInode, 2, blockSize, inodeSize)

	// Inode 10: "hello.txt"
	helloInode := &Inode{Mode: 0x8000 | 0644, Flags: EXTENTS_FL, SizeLo: 13}
	setExtent(helloInode, 0, 1, 6)
	writeInodeToImage(image, 10, helloInode, 2, blockSize, inodeSize)

	// Inode 11: symlink "link.txt" → "hello.txt" (inline)
	linkInode := &Inode{Mode: 0xA000 | 0777, SizeLo: 9}
	copy(linkInode.BlockOrExtents[:], []byte("hello.txt"))
	writeInodeToImage(image, 11, linkInode, 2, blockSize, inodeSize)

	// Inode 12: "subdir"
	subdirInode := &Inode{Mode: 0x4000 | 0755, Flags: EXTENTS_FL, SizeLo: uint32(blockSize)}
	setExtent(subdirInode, 0, 1, 5)
	writeInodeToImage(image, 12, subdirInode, 2, blockSize, inodeSize)

	// Inode 13: "subdir/target.txt"
	targetInode := &Inode{Mode: 0x8000 | 0644, Flags: EXTENTS_FL, SizeLo: 14}
	setExtent(targetInode, 0, 1, 7)
	writeInodeToImage(image, 13, targetInode, 2, blockSize, inodeSize)

	// Inode 14: symlink "subdir/rel_link" → "../hello.txt" (inline)
	relLinkInode := &Inode{Mode: 0xA000 | 0777, SizeLo: 12}
	copy(relLinkInode.BlockOrExtents[:], []byte("../hello.txt"))
	writeInodeToImage(image, 14, relLinkInode, 2, blockSize, inodeSize)

	// Inode 15: symlink "loop1" → "loop2" (inline)
	loop1Inode := &Inode{Mode: 0xA000 | 0777, SizeLo: 5}
	copy(loop1Inode.BlockOrExtents[:], []byte("loop2"))
	writeInodeToImage(image, 15, loop1Inode, 2, blockSize, inodeSize)

	// Inode 16: symlink "loop2" → "loop1" (inline)
	loop2Inode := &Inode{Mode: 0xA000 | 0777, SizeLo: 5}
	copy(loop2Inode.BlockOrExtents[:], []byte("loop1"))
	writeInodeToImage(image, 16, loop2Inode, 2, blockSize, inodeSize)

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	return &FileSystem{
		r:  sr,
		sb: Superblock{LogBlockSize: 2, InodePerGroup: 64, InodeSize: 256},
		gds: []GroupDescriptor{
			{GroupDescriptor32: GroupDescriptor32{InodeTableLo: 2}},
		},
		cache: &mockCache[string, any]{},
	}
}

func TestReadLinkInline(t *testing.T) {
	ext4fs := buildSymlinkTestFS()

	target, err := ext4fs.ReadLink("link.txt")
	if err != nil {
		t.Fatalf("ReadLink failed: %v", err)
	}
	if target != "hello.txt" {
		t.Errorf("ReadLink = %q, want %q", target, "hello.txt")
	}
}

func TestReadLinkNotSymlink(t *testing.T) {
	ext4fs := buildSymlinkTestFS()

	_, err := ext4fs.ReadLink("hello.txt")
	if err == nil {
		t.Fatal("ReadLink on regular file should fail")
	}
}

func assertFileContent(t *testing.T, ext4fs *FileSystem, path, want string) {
	t.Helper()
	f, err := ext4fs.Open(path)
	if err != nil {
		t.Fatalf("Open(%q) failed: %v", path, err)
	}
	defer f.Close()

	buf := make([]byte, 256)
	n, err := f.Read(buf)
	if err != nil && err != io.EOF {
		t.Fatalf("Read failed: %v", err)
	}
	if got := string(buf[:n]); got != want {
		t.Errorf("content = %q, want %q", got, want)
	}
}

func TestOpenFollowsSymlink(t *testing.T) {
	assertFileContent(t, buildSymlinkTestFS(), "link.txt", "Hello, World!")
}

func TestOpenRelativeSymlinkInSubdir(t *testing.T) {
	assertFileContent(t, buildSymlinkTestFS(), "subdir/rel_link", "Hello, World!")
}

func TestOpenCircularSymlink(t *testing.T) {
	ext4fs := buildSymlinkTestFS()

	_, err := ext4fs.Open("loop1")
	if err == nil {
		t.Fatal("Open on circular symlink should fail")
	}
	if !strings.Contains(err.Error(), "too many levels of symbolic links") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestLstatReturnsSymlinkInfo(t *testing.T) {
	ext4fs := buildSymlinkTestFS()

	info, err := ext4fs.Lstat("link.txt")
	if err != nil {
		t.Fatalf("Lstat failed: %v", err)
	}
	if info.Mode()&fs.ModeSymlink == 0 {
		t.Error("Lstat should return symlink mode, got non-symlink")
	}
	if info.Name() != "link.txt" {
		t.Errorf("Lstat name = %q, want %q", info.Name(), "link.txt")
	}
	if info.Size() != 9 {
		t.Errorf("Lstat size = %d, want 9 (length of target path)", info.Size())
	}
}

func TestLstatRegularFile(t *testing.T) {
	ext4fs := buildSymlinkTestFS()

	info, err := ext4fs.Lstat("hello.txt")
	if err != nil {
		t.Fatalf("Lstat failed: %v", err)
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		t.Error("Lstat on regular file should not have symlink mode")
	}
	if info.Size() != 13 {
		t.Errorf("Lstat size = %d, want 13", info.Size())
	}
}

func TestLstatNotFoundReturnsPathError(t *testing.T) {
	ext4fs := buildSymlinkTestFS()

	_, err := ext4fs.Lstat("nonexistent.txt")
	if err == nil {
		t.Fatal("Lstat on missing file should fail")
	}

	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) {
		t.Fatalf("error should wrap *fs.PathError, got %T: %v", err, err)
	}
	if pathErr.Op != "lstat" {
		t.Errorf("Op = %q, want %q", pathErr.Op, "lstat")
	}
	if pathErr.Path != "nonexistent.txt" {
		t.Errorf("Path = %q, want %q", pathErr.Path, "nonexistent.txt")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("error should wrap fs.ErrNotExist, got: %v", err)
	}
}

func TestReadLinkBoundsCheckInline(t *testing.T) {
	// Symlink inode with targetSize > 60 but no EXTENTS_FL.
	// Should fall through to the extent path and fail gracefully (not panic).
	const blockSize = 4096
	const inodeSize = 256

	totalSize := 5 * blockSize
	image := make([]byte, totalSize)

	// Root directory at block 4 with one symlink entry
	var rootDir []byte
	rootDir = append(rootDir, buildDirEntry(10, "bad_link", 7)...)
	copy(image[4*blockSize:], rootDir)

	// Inode 2: root directory
	rootInode := &Inode{Mode: 0x4000 | 0755, Flags: EXTENTS_FL, SizeLo: uint32(blockSize)}
	setExtent(rootInode, 0, 1, 4)
	writeInodeToImage(image, 2, rootInode, 2, blockSize, inodeSize)

	// Inode 10: symlink with corrupt size (100 > 60), no EXTENTS_FL, no valid extent data
	badInode := &Inode{Mode: 0xA000 | 0777, SizeLo: 100}
	copy(badInode.BlockOrExtents[:], []byte("short"))
	writeInodeToImage(image, 10, badInode, 2, blockSize, inodeSize)

	sr := io.NewSectionReader(bytes.NewReader(image), 0, int64(totalSize))
	ext4fs := &FileSystem{
		r:  sr,
		sb: Superblock{LogBlockSize: 2, InodePerGroup: 64, InodeSize: 256},
		gds: []GroupDescriptor{
			{GroupDescriptor32: GroupDescriptor32{InodeTableLo: 2}},
		},
		cache: &mockCache[string, any]{},
	}

	_, err := ext4fs.ReadLink("bad_link")
	if err == nil {
		t.Fatal("ReadLink with corrupt targetSize should fail")
	}
}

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
