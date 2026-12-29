package writer

import (
	"bufio"
	"context"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"RedisShake/internal/client"
	"RedisShake/internal/client/proto"
	"RedisShake/internal/config"
	"RedisShake/internal/entry"

	"github.com/stretchr/testify/require"
)

// slowTarget executes one command per millisecond and counts the SET commands it has executed.
type slowTarget struct {
	address            string
	noReplyOff         bool   // refuses CLIENT REPLY
	pingTextReply      string // reply to PING with a text, empty: the text, as Redis does
	noEcho             bool   // refuses ECHO
	executedSetCommand atomic.Int64
}

func (s *slowTarget) start(t *testing.T) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	s.address = listener.Addr().String()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		s.serve(conn)
	}()
}

func (s *slowTarget) serve(conn net.Conn) {
	bulk := func(text string) string { return "$" + strconv.Itoa(len(text)) + "\r\n" + text + "\r\n" }
	reader := proto.NewReader(bufio.NewReader(conn))
	replyOff := false
	for {
		request, err := reader.ReadReply()
		if err != nil {
			return
		}
		args := client.ArrayString(request, nil)
		reply := "+OK\r\n"
		switch strings.ToUpper(args[0]) {
		case "PING":
			reply = "+PONG\r\n"
			if len(args) == 2 {
				reply = s.pingTextReply
				if reply == "" {
					reply = bulk(args[1])
				}
			}
		case "ECHO":
			reply = bulk(args[1])
			if s.noEcho {
				reply = "-NOPERM this user has no permissions to run the 'echo' command\r\n"
			}
		case "CLIENT":
			if s.noReplyOff {
				reply = "-ERR Syntax error, try CLIENT (LIST | KILL ip:port)\r\n"
			} else {
				replyOff = args[2] == "OFF"
			}
		case "SET":
			time.Sleep(time.Millisecond)
			s.executedSetCommand.Add(1)
		}
		if replyOff {
			continue
		}
		if _, err := conn.Write([]byte(reply)); err != nil {
			return
		}
	}
}

func TestStandaloneWriterCloseWaitsForAllCommands(t *testing.T) {
	config.Opt.Advanced.PipelineCountLimit = 1024
	config.Opt.Advanced.TargetRedisMaxQPS = 300000
	config.Opt.Advanced.TargetRedisClientMaxQuerybufLen = 1024 * 1024

	for name, test := range map[string]struct {
		offReply  bool
		ioTimeout time.Duration
		target    *slowTarget
	}{
		"replies on":                           {target: &slowTarget{}},
		"replies off":                          {offReply: true, target: &slowTarget{}},
		"replies off, not supported by target": {offReply: true, target: &slowTarget{noReplyOff: true}},
		"replies off, PING without the text":   {offReply: true, target: &slowTarget{noReplyOff: true, pingTextReply: "+PONG\r\n"}},
		"replies off, PING refuses the text":   {offReply: true, target: &slowTarget{noReplyOff: true, pingTextReply: "-ERR backend server not found\r\n"}},
		"replies off, ECHO not allowed":        {offReply: true, target: &slowTarget{noEcho: true}},
		// The target needs 500ms for the commands and is silent until then.
		"replies off, silent for longer than the IO timeout": {offReply: true, ioTimeout: 100 * time.Millisecond, target: &slowTarget{}},
	} {
		t.Run(name, func(t *testing.T) {
			const count = 500
			test.target.start(t)
			w := NewRedisStandaloneWriter(context.Background(), &RedisWriterOptions{Address: test.target.address, OffReply: test.offReply})
			if test.ioTimeout > 0 {
				w.(*redisStandaloneWriter).client.SetTimeout(test.ioTimeout)
			}
			w.StartWrite(context.Background())
			for i := 0; i < count; i++ {
				e := entry.NewEntry()
				e.CmdName = "SET"
				e.Argv = []string{"SET", "key:" + strconv.Itoa(i), "value"}
				w.Write(e)
			}
			w.Close()
			require.EqualValues(t, count, test.target.executedSetCommand.Load())
		})
	}
}
