package writer

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	"RedisShake/internal/entry"
	"RedisShake/internal/log"

	"github.com/stretchr/testify/require"
)

func writeEntries(path string, fileType FileType, count int) {
	w := NewFileWriter(context.Background(), &FileWriterOptions{Filepath: path, FileType: string(fileType)})
	w.StartWrite(context.Background())
	for i := 0; i < count; i++ {
		e := entry.NewEntry()
		e.CmdName = "SET"
		e.Argv = []string{"SET", "key:" + strconv.Itoa(i), "value"}
		w.Write(e)
	}
	w.Close()
}

func TestFileWriterContent(t *testing.T) {
	for fileType, want := range map[FileType]string{
		CMD:  "SET key:0 value\n",
		AOF:  "*3\r\n$3\r\nSET\r\n$5\r\nkey:0\r\n$5\r\nvalue\r\n",
		JSON: `{"DbId":0,"Argv":["SET","key:0","value"],"CmdName":"SET","Group":"","Keys":null,"KeyIndexes":null,"Slots":null,"SerializedSize":35}` + "\n",
	} {
		t.Run(string(fileType), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "out")
			writeEntries(path, fileType, 1)
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, want, string(got))
		})
	}
}

// log.Panicf ends the process, so the failing writer runs in a child process.
func TestFileWriterStopsOnWriteError(t *testing.T) {
	const fullDevice = "/dev/full"
	if fileType := os.Getenv("TEST_FILE_WRITER_TYPE"); fileType != "" {
		log.Init("info", "log", os.Getenv("TEST_FILE_WRITER_LOG_DIR"), false, 0, 0, 0, false)
		count, err := strconv.Atoi(os.Getenv("TEST_FILE_WRITER_COUNT"))
		require.NoError(t, err)
		writeEntries(fullDevice, FileType(fileType), count)
		return
	}
	if _, err := os.Stat(fullDevice); err != nil {
		t.Skip("needs " + fullDevice)
	}
	for _, fileType := range FileTypes {
		for name, count := range map[string]int{"on last flush": 1, "during the copy": 5000} {
			t.Run(string(fileType)+" "+name, func(t *testing.T) {
				cmd := exec.Command(os.Args[0], "-test.run=^TestFileWriterStopsOnWriteError$")
				cmd.Env = append(os.Environ(),
					"TEST_FILE_WRITER_TYPE="+string(fileType),
					"TEST_FILE_WRITER_COUNT="+strconv.Itoa(count),
					"TEST_FILE_WRITER_LOG_DIR="+t.TempDir())
				output, err := cmd.CombinedOutput()
				require.Error(t, err, "writing to a full disk must fail")
				require.Contains(t, string(output), "no space left on device")
			})
		}
	}
}
