package sandbox

import (
	"cmp"
	"context"
	"fmt"
	"strconv"
	"strings"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/bound"
)

const searchLineCeiling = 512

// searchFiles counts the lines matching $2 in mode $7, and the files holding
// them, under $p in files whose name matches $3, entering no directory the
// rest of its args exclude. Then, each cut to $5 bytes, it prints a count and
// path per file and, after a NUL, the lines with $4 lines of context, their
// text cut to $6 bytes.
const searchFiles = `[ -e "$p" ] || exit 10
[ -r "$p" ] || exit 12
grep -q "$7" -e "$2" </dev/null
[ $? = 2 ] && exit 14
# A trailing slash keeps --exclude-dir from skipping $p itself.
d=$p
[ -d "$p" ] && d=${p%/}/
mapfile -t c < <(grep -rHIZ "$7" "${@:8}" --include="$3" -e "$2" -- "$d" |
	LC_ALL=C sed 's/\x00.*//' | uniq -c | sed 's/^ *//' | LC_ALL=C sort -t ' ' -k2)
printf '%s\0' "$(IFS=+; echo $((${c[*]%% *})))" ${#c[@]}
[ ${#c[@]} = 0 ] && exit
printf '%s\n' "${c[@]}" | head -c "$5"
printf '\0'
printf '%s\0' "${c[@]#* }" | xargs -0 grep -nHIZ --no-group-separator -C "$4" "$7" -e "$2" -- |
	LC_ALL=C sed "s/\x00\([0-9]*\)\([:-]\)\(.\{0,$6\}\).*/\2\1\2\3/" | head -c "$5"`

func (a *Activities) Search(ctx context.Context, input *pb.SearchInput) (*pb.SearchResult, error) {
	s := search{input.GetArgs()}
	abs, out, err := a.script(ctx, "search", input.GetCwd(), s.GetPath(), nil, searchFiles, s.args()...)
	if err != nil {
		return nil, err
	}
	return s.result(abs, out)
}

type search struct{ *pb.SearchArgs }

func (s search) args() []string {
	args := []string{
		s.GetPattern(), cmp.Or(s.GetGlob(), "*"), strconv.FormatUint(uint64(s.GetContext()), 10),
		strconv.Itoa(bound.TextCeiling + 1), strconv.Itoa(searchLineCeiling), s.mode(),
	}
	for _, dir := range pruned {
		args = append(args, "--exclude-dir="+dir)
	}
	return args
}

func (s search) mode() string {
	mode := "-P"
	if s.GetLiteral() {
		mode = "-F"
	}
	if s.GetIgnoreCase() {
		mode += "i"
	}
	return mode
}

// result is what searchFiles printed of abs.
func (s search) result(abs string, out []byte) (*pb.SearchResult, error) {
	m, out := field(out)
	f, out := field(out)
	matches, errM := strconv.ParseUint(m, 10, 32)
	files, errF := strconv.ParseUint(f, 10, 32)
	if errM != nil || errF != nil {
		return nil, internal("search counted %q matches in %q files", m, f)
	}
	counts, lines := field(out)
	status := []string{fmt.Sprintf("%s in %s under %s", plural(matches, "match", "matches"), plural(files, "file", "files"), abs)}
	kept, cut := bound.WholeLines(lines)
	if cut {
		var countsCut bool
		kept, countsCut = bound.WholeLines([]byte(counts))
		status = append(status, fmt.Sprintf("counts per file in place of lines past %d KiB", bound.TextCeiling>>10))
		if countsCut {
			status = append(status, fmt.Sprintf("cut at %d KiB", bound.TextCeiling>>10))
		}
		status = append(status, s.narrower(counts, files))
	}
	return &pb.SearchResult{
		Output:    bound.WithStatus(strings.ToValidUTF8(string(kept), ""), status...),
		Matches:   uint32(matches),
		Files:     uint32(files),
		Truncated: cut,
	}, nil
}

func (s search) narrower(counts string, files uint64) string {
	if files == 1 {
		return "narrow the pattern"
	}
	first, _, _ := strings.Cut(counts, "\n")
	_, path, _ := strings.Cut(first, " ")
	call := fmt.Sprintf("narrower: search(pattern: %q, path: %q", s.GetPattern(), path)
	if s.GetLiteral() {
		call += ", literal: true"
	}
	if s.GetIgnoreCase() {
		call += ", ignore_case: true"
	}
	if s.GetContext() > 0 {
		call += fmt.Sprintf(", context: %d", s.GetContext())
	}
	return call + ")"
}
