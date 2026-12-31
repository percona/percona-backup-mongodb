package storage

import (
	"fmt"
	"io"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

const (
	pbmPartToken         = ".pbmpart."
	MinValidMaxObjSizeGB = 1
)

var pbmPartRE = regexp.MustCompile(`\.pbmpart\.\d+$`)

type SplitMergeMiddleware struct {
	s          Storage
	maxObjSize int64 // in bytes
}

func NewSplitMergeMW(s Storage, maxObjSize float64) Storage {
	maxObjSizeB := int64(maxObjSize * float64(GiB))
	return &SplitMergeMiddleware{
		s:          s,
		maxObjSize: maxObjSizeB,
	}
}

func (sm *SplitMergeMiddleware) Type() Type {
	return sm.s.Type()
}

type wInfo struct {
	n   int64
	err error
}

// Save intercepts the data stream and splits a large file into multiple pbm parts
// before saving them to the storage.
func (sm *SplitMergeMiddleware) Save(name string, data io.Reader, options ...Option) error {
	fName := name
	opts := GetDefaultOpts()
	for _, opt := range options {
		if err := opt(opts); err != nil {
			return errors.Wrap(err, "processing options for save")
		}
	}
	cpBuf := opts.SaveBuf

	wInfoC := make(chan wInfo)
	for {
		pr, pw := io.Pipe()

		go func() {
			var err error
			var n int64
			if len(cpBuf) == 0 {
				n, err = io.CopyN(pw, data, sm.maxObjSize)
			} else {
				n, err = io.CopyBuffer(pw, io.LimitReader(data, sm.maxObjSize), cpBuf)
				if err == nil && n < sm.maxObjSize {
					err = io.EOF
				}
			}
			pw.Close()
			wInfoC <- wInfo{n, err}
		}()

		err := sm.s.Save(fName, pr, options...)
		if err != nil {
			return errors.Wrap(err, "save during split-merge mw")
		}

		winfo := <-wInfoC
		if winfo.err != nil {
			if winfo.err == io.EOF && winfo.n != 0 {
				break
			} else if winfo.err == io.EOF && winfo.n == 0 {
				// empty part needs to be deleted, empty base should stay
				if isPartFile(fName) {
					if err := sm.s.Delete(fName); err != nil {
						return errors.Wrap(err, "empty file deletion")
					}
				}
				break
			}
			return errors.Wrap(winfo.err, "write pipeline split-merge mw")
		}

		fName, err = createNextPart(fName)
		if err != nil {
			return errors.Wrap(err, "pbm part name creation")
		}
	}

	return nil
}

// SourceReader merges multiple pbm file parts and returns a single stream.
func (sm *SplitMergeMiddleware) SourceReader(name string) (io.ReadCloser, error) {
	fi, err := sm.fileWithParts(name)
	if err != nil &&
		!errors.Is(err, ErrEmpty) &&
		!errors.Is(err, ErrNotExist) {
		return nil, errors.Wrap(err, "list with parts for mw source reader")
	}
	if len(fi) <= 1 {
		return sm.s.SourceReader(name)
	}

	pr, pw := io.Pipe()

	go func() {
		for _, f := range fi {
			r, err := sm.s.SourceReader(f.Name)
			if err != nil {
				pw.CloseWithError(errors.Wrapf(err, "reading pbm part %s", f.Name))
				return
			}
			if _, err = io.Copy(pw, r); err != nil {
				pw.CloseWithError(errors.Wrapf(err, "copy file stream: %s:", f.Name))
				r.Close()
				return
			}
			if err = r.Close(); err != nil {
				pw.CloseWithError(errors.Wrapf(err, "closing file stream: %s", f.Name))
				return
			}
		}
		pw.Close()
	}()

	return pr, nil
}

// FileStat returns the combined file information (name & total size) for a file
// which is split into multiple pbm parts.
func (sm *SplitMergeMiddleware) FileStat(name string) (FileInfo, error) {
	fi, err := sm.fileWithParts(name)
	if err != nil &&
		!errors.Is(err, ErrEmpty) &&
		!errors.Is(err, ErrNotExist) {
		return FileInfo{}, errors.Wrap(err, "list with parts for mw file stat op")
	}
	if len(fi) <= 1 {
		return sm.s.FileStat(name)
	}

	totalSize := int64(0)
	for _, f := range fi {
		totalSize += f.Size
	}
	res := FileInfo{
		Name: fi[0].Name, // the base part has 0 index
		Size: totalSize,
	}

	return res, nil
}

type listedFileStats struct {
	Storage
	sizes map[string]int64
}

func (s listedFileStats) FileStat(name string) (FileInfo, error) {
	size, ok := s.sizes[path.Clean(name)]
	if !ok {
		return s.Storage.FileStat(name)
	}

	info := FileInfo{Name: name, Size: size}
	if size == 0 {
		return info, ErrEmpty
	}

	return info, nil
}

// ListWithFileStats returns a list and a short-lived view that reuses listed sizes
// for file stats, including individual split parts, when the listing can supply them.
func (sm *SplitMergeMiddleware) ListWithFileStats(prefix, suffix string) ([]FileInfo, Storage, error) {
	objects, err := sm.s.List(prefix, "")
	if err != nil {
		return nil, nil, errors.Wrap(err, "list files for mw list op")
	}

	return mergeListedFiles(objects, suffix), sm.withFileStats(prefix, objects), nil
}

func (sm *SplitMergeMiddleware) withFileStats(prefix string, objects []FileInfo) Storage {
	keyPrefix := path.Join(prefix)
	if keyPrefix != "" {
		keyPrefix += "/"
	}
	var sizes map[string]int64
	for _, obj := range objects {
		// The root backup listing also includes the entire PITR timeline.
		if obj.NeedsStat || (prefix == "" && strings.HasPrefix(obj.Name, defs.PITRfsPrefix+"/")) {
			continue
		}
		if sizes == nil {
			sizes = make(map[string]int64)
		}
		sizes[keyPrefix+obj.Name] = obj.Size
	}
	if sizes == nil {
		return sm
	}

	view := *sm
	view.s = listedFileStats{Storage: sm.s, sizes: sizes}
	return &view
}

// ListForScan reuses the listing for sequential reads. Only potential split files
// need a lookup table so FileStat can check the base and contiguous parts.
func (sm *SplitMergeMiddleware) ListForScan(prefix string) ([]FileInfo, Storage, error) {
	objects, err := sm.s.List(prefix, "")
	if err != nil {
		return nil, nil, errors.Wrap(err, "list files for scan")
	}

	// Parts can precede their base or have no base at all.
	split := make(map[string]bool)
	for _, obj := range objects {
		if base := GetBasePart(obj.Name); base != obj.Name {
			split[base] = true
			split[obj.Name] = true
		}
	}

	files := objects[:0]
	var parts []FileInfo
	for _, obj := range objects {
		if obj.Size >= sm.maxObjSize || split[obj.Name] {
			parts = append(parts, obj)
			continue
		}
		files = append(files, obj)
	}
	for _, file := range mergeListedFiles(parts, "") {
		file.NeedsStat = true
		files = append(files, file)
	}
	slices.SortFunc(files, func(a, b FileInfo) int { return strings.Compare(a.Name, b.Name) })
	return files, sm.withFileStats(prefix, parts), nil
}

// List returns a list of FileInfo for all files specified with prefix,
// aggregating information for files split into pbm parts.
// Result is sorted lexicographically by name.
func (sm *SplitMergeMiddleware) List(prefix, suffix string) ([]FileInfo, error) {
	var fi []FileInfo
	var err error
	if suffix == ".tmp" {
		fi, err = sm.s.List(prefix, suffix)
	} else {
		// fetch all without suffix, and filter after
		fi, err = sm.s.List(prefix, "")
	}
	if err != nil {
		return nil, errors.Wrap(err, "list files for mw list op")
	}

	return mergeListedFiles(fi, suffix), nil
}

func mergeListedFiles(fi []FileInfo, suffix string) []FileInfo {
	baseParts := map[string]int64{}
	for _, f := range fi {
		baseFile := GetBasePart(f.Name)
		if !strings.HasSuffix(baseFile, suffix) {
			continue
		}
		baseParts[baseFile] += f.Size
	}

	res := make([]FileInfo, len(baseParts))
	i := 0
	for f, s := range baseParts {
		res[i] = FileInfo{Name: f, Size: s}
		i++
	}
	slices.SortFunc(res, func(a, b FileInfo) int { return strings.Compare(a.Name, b.Name) })

	return res
}

// Delete handles the deletion of a file, including all of its split parts.
func (sm *SplitMergeMiddleware) Delete(name string) error {
	fi, err := sm.fileWithParts(name)
	if err != nil &&
		!errors.Is(err, ErrEmpty) &&
		!errors.Is(err, ErrNotExist) {
		return errors.Wrap(err, "list with parts for mw delete op")
	}
	if len(fi) <= 1 {
		return sm.s.Delete(name)
	}

	for _, f := range fi {
		if err = sm.s.Delete(f.Name); err != nil {
			return errors.Wrapf(err, "delete file part: %s", f.Name)
		}
	}

	return nil
}

// Copy handles copying a file and all its split parts to a new location.
func (sm *SplitMergeMiddleware) Copy(src, dst string) error {
	fi, err := sm.fileWithParts(src)
	if err != nil &&
		!errors.Is(err, ErrEmpty) &&
		!errors.Is(err, ErrNotExist) {
		return errors.Wrap(err, "list with parts for mw copy op")
	}
	if len(fi) <= 1 {
		return sm.s.Copy(src, dst)
	}

	dstPartName := dst
	for _, f := range fi {
		if f.Name == src {
			// copy base part
			if err = sm.s.Copy(src, dstPartName); err != nil {
				return errors.Wrap(err, "copy base part")
			}
		} else {
			dstPartName, err = createNextPart(dstPartName)
			if err != nil {
				return errors.Wrap(err, "create next part name")
			}
			if err = sm.s.Copy(f.Name, dstPartName); err != nil {
				return errors.Wrapf(err, "copy %s to %s", f.Name, dstPartName)
			}
		}
	}
	return nil
}

func (sm *SplitMergeMiddleware) DownloadStat() DownloadStat {
	return sm.s.DownloadStat()
}

func (sm *SplitMergeMiddleware) Close() error {
	c, ok := sm.s.(Closable)
	if !ok {
		return nil
	}

	return c.Close()
}

// fileWithParts fetches a list of FileInfo for the base file and all its PBM parts.
// The base part has always 0 index, and all other parts have the array index the
// same as pbm part index.
func (sm *SplitMergeMiddleware) fileWithParts(name string) ([]FileInfo, error) {
	res := []FileInfo{}

	fi, err := sm.s.FileStat(name)
	if err != nil {
		return res, errors.Wrapf(err, "fetching pbm file parts base for %s", name)
	}
	res = append(res, fi)

	if fi.Size < sm.maxObjSize {
		// optimization: If base part is smaller than lower allowed object size,
		// there's no other parts.
		return res, nil
	}

	nextPart := name
	for {
		nextPart, err = createNextPart(nextPart)
		if err != nil {
			return []FileInfo{}, errors.Wrap(err, "creating next part")
		}
		fi, err = sm.s.FileStat(nextPart)
		if err != nil {
			if err == ErrNotExist || err == ErrEmpty {
				break
			}
			return []FileInfo{}, errors.Wrap(err, "fetching next part")
		}
		res = append(res, fi)
		if fi.Size < sm.maxObjSize {
			// optimization: there's no more parts
			break
		}
	}

	return res, nil
}

// createNextPart returns file name for the next pbm part.
// Input for the name creation is the last part name: base part or any indexed part.
// For part names PBM uses following naming schema:
// file_name.pbmpart.15, where:
// - file_name is the base file name
// - `.pbmpart.` is token that identifies PBM's multi files schema naming
// - 15 is part index
//
// Example of PBM's multi-files schena on disk:
// collection-14-4294136943066280761.wt <-- base part, it has zero-based index which is omitted
// collection-14-4294136943066280761.wt.pbmpart.1 <-- second part (part index 1)
// collection-14-4294136943066280761.wt.pbmpart.2 <-- third part (part index 2)
// collection-14-4294136943066280761.wt.pbmpart.3 <-- the last part
func createNextPart(fname string) (string, error) {
	if isPartFile(fname) {
		fileParts := strings.Split(fname, ".")

		partID, err := strconv.Atoi(fileParts[len(fileParts)-1])
		if err != nil {
			return "", errors.Wrap(err, "parsing id pbm part")
		}
		partID++

		fNewName := fmt.Sprintf("%s.%d", strings.Join(fileParts[:len(fileParts)-1], "."), partID)
		return fNewName, nil
	} else {
		// creating part name based on base part: e.g. base-file.pbmpart.1
		return fmt.Sprintf("%s%s1", fname, pbmPartToken), nil
	}
}

// GetPartIndex extracts the part index from a pbm part file name.
func GetPartIndex(fname string) (int, error) {
	partID := 0
	if isPartFile(fname) {
		fileParts := strings.Split(fname, ".")

		var err error
		partID, err = strconv.Atoi(fileParts[len(fileParts)-1])
		if err != nil {
			return 0, errors.Wrap(err, "parsing id pbm part")
		}
	}

	return partID, nil
}

// GetBasePart extract base part of the file.
// Base part is file without .pbmpart.xy suffix.
func GetBasePart(fname string) string {
	base := fname

	if pbmPartRE.MatchString(fname) {
		base = strings.Split(fname, pbmPartToken)[0]
	}

	return base
}

func isPartFile(fname string) bool {
	return strings.Contains(fname, pbmPartToken)
}
