// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"unicode/utf16"
)

// gradle.properties is read by Gradle with java.util.Properties.load on an
// InputStream (Gradle 9.9.1: DefaultGradlePropertiesLoader.loadFrom ->
// GUtil.loadProperties(File) -> Properties.load(InputStream), base-services
// org/gradle/util/internal/GUtil.java 214-245). javaPropertiesLoad is a
// literal port of the JDK's Properties.load0, LineReader.readLine and
// loadConvert (OpenJDK 27.0.1, java.base/java/util/Properties.java 413-650,
// read from the JDK's lib/src.zip). Each block below names the Java it
// mirrors. What it keeps that a hand-written reader dropped: a value's
// trailing whitespace, a line continued by an odd number of backslashes,
// escapes (\t \n \r \f \uXXXX, any other escaped character as itself), a key
// ended by unescaped whitespace, ISO-8859-1 decoding of every byte.

// errPropertiesMalformed is Properties.load's IllegalArgumentException
// ("Malformed \uxxxx encoding."): Gradle fails to load the file and the
// build does not run.
var errPropertiesMalformed = errors.New("gradle.properties: malformed \\uxxxx encoding (Gradle refuses the file)")

// javaPropertiesLoad returns the properties in the order Properties.put
// would leave them (a later key replaces an earlier one).
func javaPropertiesLoad(data []byte) (map[string]string, error) {
	out := map[string]string{}
	lr := &javaLineReader{in: data}
	for {
		// load0: while ((limit = lr.readLine()) >= 0)
		limit := lr.readLine()
		if limit < 0 {
			return out, nil
		}
		buf := lr.lineBuf
		keyLen, valueStart, hasSep, precedingBackslash := 0, limit, false, false
		for keyLen < limit {
			c := buf[keyLen]
			if (c == '=' || c == ':') && !precedingBackslash {
				valueStart, hasSep = keyLen+1, true
				break
			} else if (c == ' ' || c == '\t' || c == '\f') && !precedingBackslash {
				valueStart = keyLen + 1
				break
			}
			if c == '\\' {
				precedingBackslash = !precedingBackslash
			} else {
				precedingBackslash = false
			}
			keyLen++
		}
		for valueStart < limit {
			c := buf[valueStart]
			if c != ' ' && c != '\t' && c != '\f' {
				if !hasSep && (c == '=' || c == ':') {
					hasSep = true
				} else {
					break
				}
			}
			valueStart++
		}
		key, err := javaLoadConvert(buf[:keyLen])
		if err != nil {
			return nil, err
		}
		value, err := javaLoadConvert(buf[valueStart:limit])
		if err != nil {
			return nil, err
		}
		out[key] = value
	}
}

// javaLineReader is Properties.LineReader over a whole file in memory: the
// stream's read() returning <= 0 is the end of in.
type javaLineReader struct {
	in      []byte
	off     int
	lineBuf []uint16
}

// readLine is LineReader.readLine: the length of the next logical line in
// lineBuf, or -1 at the end. (char)(byte & 0xFF) is ISO-8859-1.
func (lr *javaLineReader) readLine() int {
	lr.lineBuf = lr.lineBuf[:0]
	off, limit := lr.off, len(lr.in)
	skipWhiteSpace, appendedLineBegin, precedingBackslash := true, false, false
	for {
		if off >= limit {
			lr.off = off
			if len(lr.lineBuf) == 0 {
				return -1
			}
			if precedingBackslash {
				return len(lr.lineBuf) - 1
			}
			return len(lr.lineBuf)
		}
		c := uint16(lr.in[off])
		off++
		if skipWhiteSpace {
			if c == ' ' || c == '\t' || c == '\f' {
				continue
			}
			if !appendedLineBegin && (c == '\r' || c == '\n') {
				continue
			}
			skipWhiteSpace, appendedLineBegin = false, false
		}
		if len(lr.lineBuf) == 0 && (c == '#' || c == '!') {
			// commentLoop: consume to the line's end; EOF returns -1.
			for {
				if off >= limit {
					lr.off = off
					return -1
				}
				b := lr.in[off]
				off++
				if b == '\r' || b == '\n' {
					break
				}
			}
			skipWhiteSpace = true
			continue
		}
		if c != '\n' && c != '\r' {
			lr.lineBuf = append(lr.lineBuf, c)
			precedingBackslash = c == '\\' && !precedingBackslash
			continue
		}
		// reached EOL
		if len(lr.lineBuf) == 0 {
			skipWhiteSpace = true
			continue
		}
		if off >= limit {
			lr.off = off
			if precedingBackslash {
				return len(lr.lineBuf) - 1
			}
			return len(lr.lineBuf)
		}
		if precedingBackslash {
			// backslash at EOL is not part of the line
			lr.lineBuf = lr.lineBuf[:len(lr.lineBuf)-1]
			skipWhiteSpace, appendedLineBegin, precedingBackslash = true, true, false
			if c == '\r' && lr.in[off] == '\n' {
				off++
			}
			continue
		}
		lr.off = off
		return len(lr.lineBuf)
	}
}

// javaLoadConvert is Properties.loadConvert: \uXXXX and \t \r \n \f decoded,
// any other escaped character kept as itself, the backslash dropped.
func javaLoadConvert(in []uint16) (string, error) {
	out := make([]uint16, 0, len(in))
	for off := 0; off < len(in); {
		c := in[off]
		off++
		if c != '\\' {
			out = append(out, c)
			continue
		}
		// No bounds check in Java: readLine excludes an unescaped \ at the
		// end of the line, so one always follows.
		if off >= len(in) {
			break
		}
		c = in[off]
		off++
		if c == 'u' {
			if off > len(in)-4 {
				return "", errPropertiesMalformed
			}
			value := uint16(0)
			for k := 0; k < 4; k++ {
				d := in[off]
				off++
				switch {
				case d >= '0' && d <= '9':
					value = value<<4 + d - '0'
				case d >= 'a' && d <= 'f':
					value = value<<4 + 10 + d - 'a'
				case d >= 'A' && d <= 'F':
					value = value<<4 + 10 + d - 'A'
				default:
					return "", errPropertiesMalformed
				}
			}
			out = append(out, value)
			continue
		}
		switch c {
		case 't':
			c = '\t'
		case 'r':
			c = '\r'
		case 'n':
			c = '\n'
		case 'f':
			c = '\f'
		}
		out = append(out, c)
	}
	return string(utf16.Decode(out)), nil
}
