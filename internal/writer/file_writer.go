package writer

import (
	"RedisShake/internal/entry"
	"RedisShake/internal/log"
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type FileType string

const (
	AOF  FileType = "aof"
	CMD  FileType = "cmd"
	JSON FileType = "json"
)

var FileTypes = []FileType{CMD, AOF, JSON}

type FileWriterOptions struct {
	Filepath string `mapstructure:"filepath" default:""`
	FileType string `mapstructure:"type" default:"cmd"`
}

type fileWriter struct {
	fileType FileType
	path     string
	DbId     int
	ch       chan *entry.Entry
	chWg     sync.WaitGroup
	stat     struct {
		EntryCount int `json:"entry_count"`
	}
}

func (w *fileWriter) Write(e *entry.Entry) {
	w.ch <- e
}

func (w *fileWriter) Close() {
	close(w.ch)
	w.chWg.Wait()
}

func (w *fileWriter) Status() interface{} {
	return w.stat
}

func (w *fileWriter) StatusString() string {
	return fmt.Sprintf("exported entry count=%d", w.stat.EntryCount)
}

func (w *fileWriter) StatusConsistent() bool {
	return true
}

func NewFileWriter(ctx context.Context, opts *FileWriterOptions) Writer {
	absolutePath, err := filepath.Abs(opts.Filepath)
	if err != nil {
		log.Panicf("NewFileWriter path=[%s]: filepath.Abs error: %s", opts.Filepath, err.Error())
	}
	log.Infof("NewFileWriter absolute path=[%s],type=[%s]", absolutePath, opts.FileType)
	w := &fileWriter{
		fileType: FileType(opts.FileType),
		DbId:     0,
		path:     absolutePath,
		ch:       make(chan *entry.Entry),
	}
	w.stat.EntryCount = 0
	return w
}

func (w *fileWriter) StartWrite(ctx context.Context) (ch chan *entry.Entry) {
	w.chWg = sync.WaitGroup{}
	w.chWg.Add(1)
	go w.processWrite(ctx)
	return w.ch

}

func (w *fileWriter) processWrite(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	file, err := os.Create(w.path)
	if err != nil {
		log.Panicf("create file failed: %v", err)
		return
	}
	writer := bufio.NewWriter(file)
	for {
		select {
		case <-ctx.Done():
			// do nothing until w.ch is closed
		case <-ticker.C:
			w.checkWrite(writer.Flush())
		case e, ok := <-w.ch:
			if !ok {
				w.checkWrite(writer.Flush())
				w.checkWrite(file.Close())
				w.chWg.Done()
				return
			}
			w.stat.EntryCount++
			w.checkWrite(w.writeEntry(writer, e))
		}
	}
}

func (w *fileWriter) checkWrite(err error) {
	if err != nil {
		log.Panicf("write file failed, the file is incomplete. path=[%s], error=[%v]", w.path, err)
	}
}

func (w *fileWriter) writeEntry(writer *bufio.Writer, e *entry.Entry) error {
	var line []byte
	switch w.fileType {
	case CMD:
		line = []byte(strings.Join(e.Argv, " ") + "\n")
	case AOF:
		line = e.Serialize()
	case JSON:
		// compute SerializeSize for json result
		e.Serialize()
		encoded, err := json.Marshal(e)
		if err != nil {
			return err
		}
		line = append(encoded, '\n')
	}
	_, err := writer.Write(line)
	return err
}
