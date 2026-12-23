package mp4

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

const timescale uint32 = 1000000 // microseconds, matching ptsUs directly

type sampleMeta struct {
	size     uint32
	ptsUs    int64
	keyFrame bool
}

// Writer streams H.264 Annex B frames directly to an MP4 file on disk and writes the moov box on Close.
type Writer struct {
	file        *os.File
	bw          *bufio.Writer
	width       uint16
	height      uint16
	defaultFPS  int
	sps         []byte // raw NAL without Annex B start code
	pps         []byte // raw NAL without Annex B start code
	mdatOffset  int64
	mdatPayload int64
	mdatBytes   uint64
	samples     []sampleMeta
	basePTS     int64
	hasBasePTS  bool
	closed      bool
}

// NewWriter creates a new MP4 file at path for an H.264 video-only track.
// spsAnnexB and ppsAnnexB may include or omit Annex B start codes.
func NewWriter(path string, width, height, defaultFPS int, spsAnnexB, ppsAnnexB []byte) (*Writer, error) {
	sps := stripStartCode(spsAnnexB)
	pps := stripStartCode(ppsAnnexB)
	if len(sps) < 4 || len(pps) < 1 {
		return nil, errors.New("invalid SPS/PPS for MP4 muxer")
	}
	if width <= 0 || height <= 0 {
		return nil, fmt.Errorf("invalid dimensions %dx%d", width, height)
	}
	if defaultFPS <= 0 {
		defaultFPS = 15
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	bw := bufio.NewWriterSize(f, 256*1024)

	// 1. Write ftyp box
	ftyp := buildFtyp()
	if _, err := bw.Write(ftyp); err != nil {
		_ = f.Close()
		return nil, err
	}
	mdatOffset := int64(len(ftyp))

	// 2. Reserve 16-byte mdat header (size=1 -> 64-bit largesize)
	var mdatHdr [16]byte
	binary.BigEndian.PutUint32(mdatHdr[0:4], 1)
	copy(mdatHdr[4:8], "mdat")
	if _, err := bw.Write(mdatHdr[:]); err != nil {
		_ = f.Close()
		return nil, err
	}

	return &Writer{
		file:        f,
		bw:          bw,
		width:       uint16(width),
		height:      uint16(height),
		defaultFPS:  defaultFPS,
		sps:         append([]byte(nil), sps...),
		pps:         append([]byte(nil), pps...),
		mdatOffset:  mdatOffset,
		mdatPayload: mdatOffset + 16,
	}, nil
}

// WriteFrame converts an Annex B access unit to AVCC length-prefixed NALUs and appends it to mdat.
func (w *Writer) WriteFrame(annexB []byte, ptsUs int64, keyFrame bool) error {
	if w.closed {
		return errors.New("mp4 writer already closed")
	}
	nals := SplitAnnexB(annexB)
	if len(nals) == 0 {
		return errors.New("no NAL units found in Annex B frame")
	}
	if !w.hasBasePTS {
		w.basePTS = ptsUs
		w.hasBasePTS = true
	}
	relPTS := ptsUs - w.basePTS
	if relPTS < 0 {
		relPTS = 0
	}

	var sampleSize uint32
	var lenPrefix [4]byte
	for _, nal := range nals {
		if len(nal) == 0 {
			continue
		}
		binary.BigEndian.PutUint32(lenPrefix[:], uint32(len(nal)))
		if _, err := w.bw.Write(lenPrefix[:]); err != nil {
			return err
		}
		if _, err := w.bw.Write(nal); err != nil {
			return err
		}
		sampleSize += 4 + uint32(len(nal))
	}
	if sampleSize == 0 {
		return errors.New("empty sample after Annex B split")
	}
	w.mdatBytes += uint64(sampleSize)
	w.samples = append(w.samples, sampleMeta{
		size:     sampleSize,
		ptsUs:    relPTS,
		keyFrame: keyFrame,
	})
	return nil
}

// FrameCount returns the number of frames written so far.
func (w *Writer) FrameCount() int64 {
	return int64(len(w.samples))
}

// DurationUs returns the approximate duration in microseconds of written samples.
func (w *Writer) DurationUs() int64 {
	n := len(w.samples)
	if n == 0 {
		return 0
	}
	if n == 1 {
		return int64(timescale) / int64(w.defaultFPS)
	}
	lastDelta := w.samples[n-1].ptsUs - w.samples[n-2].ptsUs
	if lastDelta <= 0 {
		lastDelta = int64(timescale) / int64(w.defaultFPS)
	}
	return w.samples[n-1].ptsUs + lastDelta
}

// Close patches the mdat size, writes the moov atom, and closes the file.
func (w *Writer) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	if err := w.bw.Flush(); err != nil {
		_ = w.file.Close()
		return err
	}
	if len(w.samples) == 0 {
		_ = w.file.Close()
		return errors.New("no frames written to MP4")
	}

	// Write moov box at end of mdat
	moov := w.buildMoov()
	if _, err := w.file.Write(moov); err != nil {
		_ = w.file.Close()
		return err
	}

	// Patch 64-bit mdat largesize
	totalMdatSize := uint64(16) + w.mdatBytes
	var sizeBuf [8]byte
	binary.BigEndian.PutUint64(sizeBuf[:], totalMdatSize)
	if _, err := w.file.Seek(w.mdatOffset+8, io.SeekStart); err != nil {
		_ = w.file.Close()
		return err
	}
	if _, err := w.file.Write(sizeBuf[:]); err != nil {
		_ = w.file.Close()
		return err
	}
	if err := w.file.Sync(); err != nil {
		_ = w.file.Close()
		return err
	}
	return w.file.Close()
}

// Abort closes the file without finalizing.
func (w *Writer) Abort() {
	if w.closed {
		return
	}
	w.closed = true
	_ = w.file.Close()
}

// SplitAnnexB splits an H.264 Annex B byte stream into individual NAL units (without start codes).
func SplitAnnexB(data []byte) [][]byte {
	var nals [][]byte
	n := len(data)
	i := 0
	start := -1
	for i < n {
		scLen := 0
		if i+3 < n && data[i] == 0 && data[i+1] == 0 && data[i+2] == 0 && data[i+3] == 1 {
			scLen = 4
		} else if i+2 < n && data[i] == 0 && data[i+1] == 0 && data[i+2] == 1 {
			scLen = 3
		}
		if scLen > 0 {
			if start >= 0 && i > start {
				nals = append(nals, data[start:i])
			}
			i += scLen
			start = i
		} else {
			i++
		}
	}
	if start >= 0 && start < n {
		nals = append(nals, data[start:n])
	}
	return nals
}

func stripStartCode(b []byte) []byte {
	if len(b) >= 4 && b[0] == 0 && b[1] == 0 && b[2] == 0 && b[3] == 1 {
		return b[4:]
	}
	if len(b) >= 3 && b[0] == 0 && b[1] == 0 && b[2] == 1 {
		return b[3:]
	}
	return b
}

func box(kind string, payload []byte) []byte {
	out := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(out[0:4], uint32(len(out)))
	copy(out[4:8], kind)
	copy(out[8:], payload)
	return out
}

func fullBox(kind string, version byte, flags uint32, payload []byte) []byte {
	out := make([]byte, 12+len(payload))
	binary.BigEndian.PutUint32(out[0:4], uint32(len(out)))
	copy(out[4:8], kind)
	out[8] = version
	out[9] = byte(flags >> 16)
	out[10] = byte(flags >> 8)
	out[11] = byte(flags)
	copy(out[12:], payload)
	return out
}

func concat(parts ...[]byte) []byte {
	total := 0
	for _, p := range parts {
		total += len(p)
	}
	out := make([]byte, 0, total)
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func buildFtyp() []byte {
	var p []byte
	p = append(p, "isom"...)
	p = binary.BigEndian.AppendUint32(p, 0x00000200)
	p = append(p, "isom"...)
	p = append(p, "iso2"...)
	p = append(p, "avc1"...)
	p = append(p, "mp41"...)
	return box("ftyp", p)
}

func (w *Writer) buildMoov() []byte {
	n := len(w.samples)
	defaultDur := uint32(timescale / uint32(w.defaultFPS))
	durations := make([]uint32, n)
	var totalDur uint64
	for i := 0; i < n-1; i++ {
		d := w.samples[i+1].ptsUs - w.samples[i].ptsUs
		if d <= 0 {
			d = int64(defaultDur)
		}
		durations[i] = uint32(d)
		totalDur += uint64(d)
	}
	if n == 1 {
		durations[0] = defaultDur
		totalDur = uint64(defaultDur)
	} else {
		avg := uint32(totalDur / uint64(n-1))
		if avg == 0 {
			avg = defaultDur
		}
		durations[n-1] = avg
		totalDur += uint64(avg)
	}

	mvhd := buildMvhd(totalDur)
	tkhd := buildTkhd(totalDur, w.width, w.height)
	mdhd := buildMdhd(totalDur)
	hdlr := buildHdlr()
	vmhd := fullBox("vmhd", 0, 1, make([]byte, 8))
	dref := fullBox("dref", 0, 0, concat(
		binary.BigEndian.AppendUint32(nil, 1),
		fullBox("url ", 0, 1, nil),
	))
	dinf := box("dinf", dref)

	stsd := buildStsd(w.width, w.height, w.sps, w.pps)
	stts := buildStts(durations)
	stss := buildStss(w.samples)
	stsc := buildStsc(uint32(n))
	stsz := buildStsz(w.samples)
	co64 := buildCo64(uint64(w.mdatPayload))

	stblParts := [][]byte{stsd, stts}
	if stss != nil {
		stblParts = append(stblParts, stss)
	}
	stblParts = append(stblParts, stsc, stsz, co64)
	stbl := box("stbl", concat(stblParts...))
	minf := box("minf", concat(vmhd, dinf, stbl))
	mdia := box("mdia", concat(mdhd, hdlr, minf))
	trak := box("trak", concat(tkhd, mdia))
	return box("moov", concat(mvhd, trak))
}

func buildMvhd(duration uint64) []byte {
	// version 1 (64-bit times & duration)
	p := make([]byte, 0, 108)
	p = binary.BigEndian.AppendUint64(p, 0) // creation_time
	p = binary.BigEndian.AppendUint64(p, 0) // modification_time
	p = binary.BigEndian.AppendUint32(p, timescale)
	p = binary.BigEndian.AppendUint64(p, duration)
	p = binary.BigEndian.AppendUint32(p, 0x00010000) // rate 1.0
	p = binary.BigEndian.AppendUint16(p, 0x0100)     // volume 1.0
	p = append(p, make([]byte, 10)...)               // reserved
	// identity matrix (36 bytes)
	matrix := [9]uint32{0x00010000, 0, 0, 0, 0x00010000, 0, 0, 0, 0x40000000}
	for _, m := range matrix {
		p = binary.BigEndian.AppendUint32(p, m)
	}
	p = append(p, make([]byte, 24)...)       // pre_defined
	p = binary.BigEndian.AppendUint32(p, 2)  // next_track_ID
	return fullBox("mvhd", 1, 0, p)
}

func buildTkhd(duration uint64, width, height uint16) []byte {
	// version 1, flags = 3 (enabled | in_movie)
	p := make([]byte, 0, 92)
	p = binary.BigEndian.AppendUint64(p, 0) // creation_time
	p = binary.BigEndian.AppendUint64(p, 0) // modification_time
	p = binary.BigEndian.AppendUint32(p, 1) // track_ID
	p = binary.BigEndian.AppendUint32(p, 0) // reserved
	p = binary.BigEndian.AppendUint64(p, duration)
	p = append(p, make([]byte, 8)...)       // reserved
	p = binary.BigEndian.AppendUint16(p, 0) // layer
	p = binary.BigEndian.AppendUint16(p, 0) // alternate_group
	p = binary.BigEndian.AppendUint16(p, 0) // volume
	p = binary.BigEndian.AppendUint16(p, 0) // reserved
	matrix := [9]uint32{0x00010000, 0, 0, 0, 0x00010000, 0, 0, 0, 0x40000000}
	for _, m := range matrix {
		p = binary.BigEndian.AppendUint32(p, m)
	}
	p = binary.BigEndian.AppendUint32(p, uint32(width)<<16)
	p = binary.BigEndian.AppendUint32(p, uint32(height)<<16)
	return fullBox("tkhd", 1, 0x000003, p)
}

func buildMdhd(duration uint64) []byte {
	p := make([]byte, 0, 32)
	p = binary.BigEndian.AppendUint64(p, 0)
	p = binary.BigEndian.AppendUint64(p, 0)
	p = binary.BigEndian.AppendUint32(p, timescale)
	p = binary.BigEndian.AppendUint64(p, duration)
	p = binary.BigEndian.AppendUint16(p, 0x55C4) // "und"
	p = binary.BigEndian.AppendUint16(p, 0)
	return fullBox("mdhd", 1, 0, p)
}

func buildHdlr() []byte {
	p := make([]byte, 0, 32)
	p = binary.BigEndian.AppendUint32(p, 0) // pre_defined
	p = append(p, "vide"...)
	p = append(p, make([]byte, 12)...)
	p = append(p, "BSV Video\x00"...)
	return fullBox("hdlr", 0, 0, p)
}

func buildAvcC(sps, pps []byte) []byte {
	p := make([]byte, 0, 11+len(sps)+len(pps))
	p = append(p, 1)      // configurationVersion
	p = append(p, sps[1]) // AVCProfileIndication
	p = append(p, sps[2]) // profile_compatibility
	p = append(p, sps[3]) // AVCLevelIndication
	p = append(p, 0xFF)   // lengthSizeMinusOne = 3 (4-byte NAL length)
	p = append(p, 0xE1)   // numOfSequenceParameterSets = 1
	p = binary.BigEndian.AppendUint16(p, uint16(len(sps)))
	p = append(p, sps...)
	p = append(p, 1) // numOfPictureParameterSets = 1
	p = binary.BigEndian.AppendUint16(p, uint16(len(pps)))
	p = append(p, pps...)
	return box("avcC", p)
}

func buildStsd(width, height uint16, sps, pps []byte) []byte {
	avc1 := make([]byte, 0, 78+len(sps)+len(pps)+32)
	avc1 = append(avc1, make([]byte, 6)...)          // reserved
	avc1 = binary.BigEndian.AppendUint16(avc1, 1)    // data_reference_index
	avc1 = append(avc1, make([]byte, 16)...)         // pre_defined + reserved
	avc1 = binary.BigEndian.AppendUint16(avc1, width)
	avc1 = binary.BigEndian.AppendUint16(avc1, height)
	avc1 = binary.BigEndian.AppendUint32(avc1, 0x00480000) // horizresolution 72 dpi
	avc1 = binary.BigEndian.AppendUint32(avc1, 0x00480000) // vertresolution 72 dpi
	avc1 = binary.BigEndian.AppendUint32(avc1, 0)          // reserved
	avc1 = binary.BigEndian.AppendUint16(avc1, 1)          // frame_count
	avc1 = append(avc1, make([]byte, 32)...)               // compressorname
	avc1 = binary.BigEndian.AppendUint16(avc1, 0x0018)     // depth = 24
	avc1 = binary.BigEndian.AppendUint16(avc1, 0xFFFF)     // pre_defined = -1
	avc1 = append(avc1, buildAvcC(sps, pps)...)
	avc1Box := box("avc1", avc1)

	p := binary.BigEndian.AppendUint32(nil, 1) // entry_count
	p = append(p, avc1Box...)
	return fullBox("stsd", 0, 0, p)
}

func buildStts(durations []uint32) []byte {
	type entry struct{ count, delta uint32 }
	var entries []entry
	for _, d := range durations {
		if len(entries) > 0 && entries[len(entries)-1].delta == d {
			entries[len(entries)-1].count++
		} else {
			entries = append(entries, entry{count: 1, delta: d})
		}
	}
	p := make([]byte, 0, 4+len(entries)*8)
	p = binary.BigEndian.AppendUint32(p, uint32(len(entries)))
	for _, e := range entries {
		p = binary.BigEndian.AppendUint32(p, e.count)
		p = binary.BigEndian.AppendUint32(p, e.delta)
	}
	return fullBox("stts", 0, 0, p)
}

func buildStss(samples []sampleMeta) []byte {
	var syncs []uint32
	for i, s := range samples {
		if s.keyFrame {
			syncs = append(syncs, uint32(i+1))
		}
	}
	if len(syncs) == 0 {
		return nil
	}
	p := make([]byte, 0, 4+len(syncs)*4)
	p = binary.BigEndian.AppendUint32(p, uint32(len(syncs)))
	for _, idx := range syncs {
		p = binary.BigEndian.AppendUint32(p, idx)
	}
	return fullBox("stss", 0, 0, p)
}

func buildStsc(sampleCount uint32) []byte {
	p := make([]byte, 0, 16)
	p = binary.BigEndian.AppendUint32(p, 1)           // entry_count
	p = binary.BigEndian.AppendUint32(p, 1)           // first_chunk
	p = binary.BigEndian.AppendUint32(p, sampleCount) // samples_per_chunk
	p = binary.BigEndian.AppendUint32(p, 1)           // sample_description_index
	return fullBox("stsc", 0, 0, p)
}

func buildStsz(samples []sampleMeta) []byte {
	p := make([]byte, 0, 8+len(samples)*4)
	p = binary.BigEndian.AppendUint32(p, 0) // sample_size = 0 (variable)
	p = binary.BigEndian.AppendUint32(p, uint32(len(samples)))
	for _, s := range samples {
		p = binary.BigEndian.AppendUint32(p, s.size)
	}
	return fullBox("stsz", 0, 0, p)
}

func buildCo64(offset uint64) []byte {
	p := make([]byte, 0, 12)
	p = binary.BigEndian.AppendUint32(p, 1) // entry_count
	p = binary.BigEndian.AppendUint64(p, offset)
	return fullBox("co64", 0, 0, p)
}
