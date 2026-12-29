package smtp

import (
	"errors"
	"io"
)

var ErrTooLongLine = errors.New("smtp: too long a line in input stream")

// lineLimitReader reads from the underlying Reader but restricts
// line length of lines in input stream to a certain length.
//
// If line length exceeds the limit - Read returns ErrTooLongLine
type lineLimitReader struct {
	R         io.Reader
	LineLimit int

	curLineLength int
}

func (r *lineLimitReader) Read(b []byte) (int, error) {
	if r.curLineLength > r.LineLimit && r.LineLimit > 0 {
		return 0, ErrTooLongLine
	}

	n, err := r.R.Read(b)
	if err != nil {
		return n, err
	}

	if r.LineLimit == 0 {
		return n, nil
	}

	for _, chr := range b[:n] {
		if chr == '\n' {
			r.curLineLength = 0
		}
		r.curLineLength++

		if r.curLineLength > r.LineLimit {
			return 0, ErrTooLongLine
		}
	}

	return n, nil
}

// maxReplyLength is how much a client reads of one reply. RFC 5321 limits the
// lines of a reply (section 4.5.3.1.5), but not their number.
const maxReplyLength = 64 << 10

var errTooLongReply = errors.New("smtp: too long a reply from the server")

// replyLimitReader reads the replies of a server, each up to maxReplyLength.
type replyLimitReader struct {
	r        io.Reader
	left     int
	exceeded bool
}

// next allows for one more reply. It does nothing once a reply was too long,
// because the rest of that must not be taken for the next one.
func (r *replyLimitReader) next() {
	if !r.exceeded {
		r.left = maxReplyLength
	}
}

func (r *replyLimitReader) Read(b []byte) (int, error) {
	if r.left <= 0 {
		r.exceeded = true
		return 0, errTooLongReply
	}
	if len(b) > r.left {
		b = b[:r.left]
	}
	n, err := r.r.Read(b)
	r.left -= n
	return n, err
}
