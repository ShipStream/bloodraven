// Package pitrreplay replays the binlog files of a point-in-time restore
// through a replication channel of the restore target, so that MySQL applies
// them with several workers. It is the source of that channel (it serves only
// the planned transactions of the staged files) and the driver that creates,
// watches and removes the channel.
//
// It is an optimisation of restore.py's serial replay, which stays the way for
// everything unusual: Run says so before it starts anything.
package pitrreplay

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/go-mysql-org/go-mysql/replication"

	"github.com/shipstream/bloodraven/internal/pitrplan"
)

const (
	headerSize = replication.EventHeaderSize
	// maxEventBytes is the largest event the planner lets into a plan.
	maxEventBytes = pitrplan.MaxEventBytesCap

	// Offsets of the event header and of FORMAT_DESCRIPTION's fields.
	kindOffset     = 4
	serverIDOffset = 5
	sizeOffset     = 9
	logPosOffset   = 13
	flagsOffset    = 17
	createdOffset  = headerSize + 2 + 50
	headerLengths  = createdOffset + 4 + 1

	artificialFlag = 0x20
)

// eventReader frames a binlog file. next reads an event's header; raw or skip
// then consumes the rest of it.
type eventReader struct {
	br     *bufio.Reader
	offset int64 // of the current event
	size   int64
	buf    []byte
	read   bool // the current event was consumed
}

func newEventReader(r io.ReaderAt, offset int64) *eventReader {
	return &eventReader{
		br:     bufio.NewReaderSize(io.NewSectionReader(r, offset, 1<<62), 1<<18),
		offset: offset, read: true, buf: make([]byte, headerSize, 1<<16),
	}
}

// next returns the kind of the next event. io.EOF means that the file ends
// after the previous one.
func (r *eventReader) next() (replication.EventType, error) {
	if !r.read {
		if err := r.skip(); err != nil {
			return 0, err
		}
	}
	r.offset += r.size
	r.size = 0
	if _, err := io.ReadFull(r.br, r.buf[:headerSize]); err != nil {
		if errors.Is(err, io.EOF) {
			return 0, io.EOF
		}
		return 0, fmt.Errorf("event header at offset %d: %w", r.offset, err)
	}
	r.size, r.read = int64(binary.LittleEndian.Uint32(r.buf[sizeOffset:])), false
	if r.size < headerSize || r.size > maxEventBytes {
		return 0, fmt.Errorf("event at offset %d declares %d bytes", r.offset, r.size)
	}
	return replication.EventType(r.buf[kindOffset]), nil
}

// raw returns the whole current event. It is valid until the next call.
func (r *eventReader) raw() ([]byte, error) {
	if int64(cap(r.buf)) < r.size {
		r.buf = append(make([]byte, 0, r.size), r.buf[:headerSize]...)
	}
	r.buf = r.buf[:r.size]
	r.read = true
	if _, err := io.ReadFull(r.br, r.buf[headerSize:]); err != nil {
		return nil, fmt.Errorf("event at offset %d is cut off: %w", r.offset, noEOF(err))
	}
	return r.buf, nil
}

func (r *eventReader) skip() error {
	r.read = true
	if _, err := r.br.Discard(int(r.size - headerSize)); err != nil {
		return fmt.Errorf("event at offset %d is cut off: %w", r.offset, noEOF(err))
	}
	return nil
}

func noEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// binlogFile is an open binlog file whose FORMAT_DESCRIPTION was read.
type binlogFile struct {
	*os.File
	format          []byte
	checksums       bool // events carry a CRC32
	queryPostHeader int
}

func openBinlog(path string) (*binlogFile, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	b := &binlogFile{File: f}
	if err := b.readFormat(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return b, nil
}

func (b *binlogFile) readFormat() error {
	magic := make([]byte, len(replication.BinLogFileHeader))
	if _, err := b.ReadAt(magic, 0); err != nil {
		return fmt.Errorf("binlog header: %w", err)
	}
	if string(magic) != string(replication.BinLogFileHeader) {
		return errors.New("not a binlog file")
	}
	r := newEventReader(b, int64(len(magic)))
	kind, err := r.next()
	if err != nil {
		return err
	}
	raw, err := r.raw()
	if err != nil {
		return err
	}
	// The checksum algorithm and a checksum of its own end the event.
	if kind != replication.FORMAT_DESCRIPTION_EVENT || len(raw) < headerLengths+int(replication.QUERY_EVENT)+5 {
		return fmt.Errorf("the first event is %s of %d bytes, no usable FORMAT_DESCRIPTION", kind, len(raw))
	}
	if !checksumOK(raw) {
		return errors.New("FORMAT_DESCRIPTION fails its CRC32")
	}
	switch algorithm := replication.BinlogChecksum(raw[len(raw)-5]); algorithm {
	case replication.BINLOG_CHECKSUM_ALG_OFF:
	case replication.BINLOG_CHECKSUM_ALG_CRC32:
		b.checksums = true
	default:
		return fmt.Errorf("unknown checksum algorithm %d", algorithm)
	}
	if raw[headerLengths-1] != headerSize {
		return fmt.Errorf("event headers of %d bytes", raw[headerLengths-1])
	}
	b.queryPostHeader = int(raw[headerLengths+int(replication.QUERY_EVENT)-1])
	b.format = append([]byte(nil), raw...)
	return nil
}

// body is the event without its header and checksum, which it verifies.
func (b *binlogFile) body(raw []byte) ([]byte, error) {
	if !b.checksums {
		return raw[headerSize:], nil
	}
	if len(raw) < headerSize+4 || !checksumOK(raw) {
		return nil, fmt.Errorf("%s fails its CRC32", replication.EventType(raw[kindOffset]))
	}
	return raw[headerSize : len(raw)-4], nil
}

func checksumOK(raw []byte) bool {
	n := len(raw) - 4
	return binary.LittleEndian.Uint32(raw[n:]) == crc32.ChecksumIEEE(raw[:n])
}

func setChecksum(raw []byte) {
	n := len(raw) - 4
	binary.LittleEndian.PutUint32(raw[n:], crc32.ChecksumIEEE(raw[:n]))
}

func isGTIDEvent(kind replication.EventType) bool {
	return kind == replication.GTID_EVENT || kind == replication.GTID_TAGGED_LOG_EVENT
}

// bookkeeping reports events that belong to a file and never to a transaction.
func bookkeeping(kind replication.EventType) bool {
	switch kind {
	case replication.PREVIOUS_GTIDS_EVENT, replication.ROTATE_EVENT, replication.STOP_EVENT,
		replication.HEARTBEAT_EVENT, replication.HEARTBEAT_LOG_EVENT_V2, replication.IGNORABLE_EVENT,
		replication.TRANSACTION_CONTEXT_EVENT, replication.VIEW_CHANGE_EVENT:
		return true
	}
	return false
}

// eventGTID decodes the body of a GTID event.
func eventGTID(kind replication.EventType, body []byte) (g pitrplan.GTID, err error) {
	if kind == replication.GTID_EVENT {
		if len(body) < 1+16+8 {
			return g, fmt.Errorf("GTID event of %d bytes", len(body))
		}
		g = pitrplan.GTID{SID: formatUUID(body[1:17]), GNO: int64(binary.LittleEndian.Uint64(body[17:]))} //nolint:gosec // checked below
	} else {
		// go-mysql's decoder does not check every length.
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("undecodable tagged GTID event: %v", r)
			}
		}()
		var ev replication.GtidTaggedLogEvent
		if err := ev.Decode(body); err != nil {
			return g, err
		}
		if len(ev.SID) != 16 {
			return g, fmt.Errorf("tagged GTID event with a source id of %d bytes", len(ev.SID))
		}
		g = pitrplan.GTID{SID: formatUUID(ev.SID), GNO: ev.GNO}
		if tag := ev.Tag.String(); tag != "" {
			g.SID += ":" + strings.ToLower(tag)
		}
	}
	if g.GNO < 1 || g.GNO > pitrplan.MaxGNO {
		return g, fmt.Errorf("GTID number %d", g.GNO)
	}
	return g, nil
}

func formatUUID(b []byte) string {
	h := hex.EncodeToString(b)
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// decodeGTIDSet decodes the GTID set of a COM_BINLOG_DUMP_GTID, which has the
// encoding of a PREVIOUS_GTIDS event. go-mysql's decoder loses tags of a UUID
// that has only tagged transactions.
func decodeGTIDSet(data []byte) (pitrplan.Set, error) {
	d := &decoder{data: data}
	head := d.bytes(8)
	if d.err != nil {
		return nil, d.err
	}
	tagged := head[7] == 1
	var count uint64
	if tagged {
		if head[0] != 1 {
			return nil, fmt.Errorf("unknown GTID set format %d", head[0])
		}
		count = binary.LittleEndian.Uint64(append(append([]byte(nil), head[1:7]...), 0, 0))
	} else {
		count = binary.LittleEndian.Uint64(head)
	}
	var text strings.Builder
	for i := uint64(0); i < count && d.err == nil; i++ {
		sid := d.bytes(16)
		if d.err != nil {
			break
		}
		if i > 0 {
			text.WriteByte(',')
		}
		text.WriteString(formatUUID(sid))
		if tagged {
			if n := d.bytes(1); d.err == nil {
				if n[0]&1 != 0 || n[0]>>1 > 32 {
					return nil, fmt.Errorf("tag length %#x", n[0])
				}
				if tag := d.bytes(int(n[0] >> 1)); len(tag) > 0 {
					text.WriteByte(':')
					text.Write(tag)
				}
			}
		}
		intervals := d.uint64()
		if d.err != nil || intervals == 0 || intervals > uint64(len(d.data))/16 {
			return nil, fmt.Errorf("a source with %d intervals in %d bytes", intervals, len(d.data))
		}
		for ; intervals > 0; intervals-- {
			start, end := d.uint64(), d.uint64()
			if start < 1 || end <= start || end-1 > pitrplan.MaxGNO {
				return nil, fmt.Errorf("interval [%d, %d)", start, end)
			}
			text.WriteString(":" + strconv.FormatUint(start, 10) + "-" + strconv.FormatUint(end-1, 10))
		}
	}
	if d.err != nil {
		return nil, d.err
	}
	if len(d.data) != 0 {
		return nil, fmt.Errorf("%d bytes after the set", len(d.data))
	}
	return pitrplan.ParseSet(text.String())
}

// decoder takes bounds-checked fields off the front of data. After an error
// it returns nothing.
type decoder struct {
	data []byte
	err  error
}

func (d *decoder) bytes(n int) []byte {
	if d.err == nil && (n < 0 || n > len(d.data)) {
		d.err = fmt.Errorf("needs %d bytes, has %d", n, len(d.data))
	}
	if d.err != nil {
		return nil
	}
	b := d.data[:n]
	d.data = d.data[n:]
	return b
}

func (d *decoder) byte() byte {
	if b := d.bytes(1); b != nil {
		return b[0]
	}
	return 0
}

func (d *decoder) uint16() uint16 {
	if b := d.bytes(2); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}

func (d *decoder) uint32() uint32 {
	if b := d.bytes(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func (d *decoder) uint64() uint64 {
	if b := d.bytes(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

// lengthEncoded is MySQL's length-encoded integer.
func (d *decoder) lengthEncoded() uint64 {
	b := d.bytes(1)
	if b == nil {
		return 0
	}
	n := 0
	switch b[0] {
	case 0xfc:
		n = 2
	case 0xfd:
		n = 3
	case 0xfe:
		n = 8
	case 0xfb, 0xff:
		d.err = fmt.Errorf("length byte %#x", b[0])
		return 0
	default:
		return uint64(b[0])
	}
	var v uint64
	for i, c := range d.bytes(n) {
		v |= uint64(c) << (8 * i)
	}
	return v
}
