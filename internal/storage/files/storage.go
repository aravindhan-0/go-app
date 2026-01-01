package files

import (
	"context"
	"databot/internal/model"
	"databot/internal/storage"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type FileStorage struct {
	baseDir string
	mu      sync.Mutex
	// We might want to rotate files or append.
	// For simplicity: One file per run? Or one per hour?
	currentFile *os.File
}

func NewFileStorage(baseDir string) (storage.DataRepository, error) {
	if err := os.MkdirAll(baseDir, 0755); err != nil {
		return nil, err
	}

	// Open file immediately
	filename := fmt.Sprintf("market_data_%s.bin", time.Now().Format("20060102_150405"))
	f, err := os.OpenFile(filepath.Join(baseDir, filename), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}

	return &FileStorage{
		baseDir:     baseDir,
		currentFile: f,
	}, nil
}

func (fs *FileStorage) SaveRaw(ctx context.Context, data []model.RawMarketData) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	for _, item := range data {
		// Simple Binary Format:
		// [Timestamp_Nano(8)][Len(4)][Payload...]

		ts := uint64(item.Timestamp.UnixNano())
		payloadLen := uint32(len(item.Payload))

		if err := binary.Write(fs.currentFile, binary.LittleEndian, ts); err != nil {
			return err
		}
		if err := binary.Write(fs.currentFile, binary.LittleEndian, payloadLen); err != nil {
			return err
		}
		if _, err := fs.currentFile.Write(item.Payload); err != nil {
			return err
		}
	}

	return nil
}
