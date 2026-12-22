package immutable

import (
	"encoding/binary"
	"hash/crc32"
)

const (
	checksumFormat = 2
	checksumBlock  = 32 * 1024
	maxChunkSize   = 4 * 1024 * 1024
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func checksums(payload []byte) []byte {
	entries := make([]byte, 4*((len(payload)+checksumBlock-1)/checksumBlock))
	for index := 0; len(payload) != 0; index += 4 {
		count := len(payload)
		if count > checksumBlock {
			count = checksumBlock
		}
		binary.LittleEndian.PutUint32(entries[index:], crc32.Checksum(payload[:count], castagnoli))
		payload = payload[count:]
	}
	return entries
}
