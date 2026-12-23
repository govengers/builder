package model

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/glob"
)

// The bounds of the files a split run's closing part is given (B140): what one assignment names,
// and the run's files between agents hold.
const MaximumClosingInputs = 1000

// MaximumPartOutputBytes bounds the outputs one part run keeps (B140).
const MaximumPartOutputBytes = 1 << 30

// ClosingInputsDirectory is where a closing part's inputs lie: the first segment of their names
// among the run's files, and their place in the sandbox below /opt/builder.
const ClosingInputsDirectory = "inputs"

// PartFiles are the files of a split run's part (B140): a part's run declares Outputs, the closing
// part's run is given Inputs. A run that is neither has none.
type PartFiles struct {
	Outputs []string    `json:"outputs,omitempty"`
	Inputs  []PartInput `json:"inputs,omitempty"`
}

// PartInput is one file a closing part is given: its name below the inputs directory
// (<part>/<path>, a shard's <part>/<index>/<path>) and the sha256 of its bytes.
type PartInput struct {
	Name       string `json:"name"`
	SHA256     string `json:"sha256"`
	Executable bool   `json:"executable,omitempty"`
}

// Unwritten is the first declared output of which files hold none, false when each has one.
func (f PartFiles) Unwritten(files []RunBlob) (string, bool) {
	for _, pattern := range f.Outputs {
		if !slices.ContainsFunc(files, func(file RunBlob) bool { return glob.Match(pattern, file.Name) }) {
			return pattern, true
		}
	}
	return "", false
}

// None says whether there are no files at all.
func (f PartFiles) None() bool { return len(f.Outputs) == 0 && len(f.Inputs) == 0 }

// Policy is the execution policy a run with these files is recorded and looked up under (B74,
// B140): the policy and what the run declares or is given, hashed. A run that stores other files,
// or is given other bytes, is never answered from this one. A run without files keeps the policy.
func (f PartFiles) Policy(policy string) string {
	if f.None() || policy == "" {
		return policy
	}
	sorted := PartFiles{Outputs: slices.Sorted(slices.Values(f.Outputs)), Inputs: slices.Clone(f.Inputs)}
	slices.SortFunc(sorted.Inputs, func(left, right PartInput) int { return strings.Compare(left.Name, right.Name) })
	encoded, err := json.Marshal(sorted)
	if err != nil {
		panic("model: encode a part's files: " + err.Error()) // strings and booleans only
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(append([]byte(policy+" files "), encoded...)))
}

// ClosingInputName is the name of a part's file as the closing part is given it.
func ClosingInputName(part Run, name string) string {
	if part.Shard.Total != 0 {
		return part.Part + "/" + strconv.Itoa(part.Shard.Index) + "/" + name
	}
	return part.Part + "/" + name
}

// Policy is the execution policy the run is recorded and looked up under: the executor's, marked
// with the run's shard (B137) and files (B140).
func (r Run) Policy(executors string) string { return r.Files.Policy(r.Shard.Policy(executors)) }

// ClosingInputsError is why the parts' outputs cannot be given to the closing part (B140): the
// summary the split run ends errored with.
type ClosingInputsError string

func (r ClosingInputsError) Error() string { return string(r) }

// ClosingInputs are the files the closing part is given of its sibling parts' files (B140), in
// the parts' order and by name, and the rows its run holds them under. A set over a bound is
// refused whole, never cut, and so is one without a file of an output a part declared: every
// part given here is green, so the record lost it, and the closing part would judge without it.
func ClosingInputs(parts []Run, files map[uuid.UUID][]RunBlob) ([]PartInput, []RunBlob, error) {
	var inputs []PartInput
	var rows []RunBlob
	var bytes int64
	count := 0
	for _, held := range files {
		count += len(held)
	}
	// before any output is looked for: files over the bound are read cut off
	if count > MaximumClosingInputs {
		return nil, nil, ClosingInputsError("closing not run: the parts' outputs are over " + strconv.Itoa(MaximumClosingInputs) + " files")
	}
	for _, part := range parts {
		held := slices.Clone(files[part.ID])
		if pattern, unwritten := part.Files.Unwritten(held); unwritten {
			return nil, nil, ClosingInputsError(SummaryLine("closing not run: the record holds no file of the output " + pattern + " of " + part.PartLabel()))
		}
		slices.SortFunc(held, func(left, right RunBlob) int { return strings.Compare(left.Name, right.Name) })
		for _, file := range held {
			name := ClosingInputName(part, file.Name)
			row := file
			row.Name = ClosingInputsDirectory + "/" + name
			if len(row.Name) > MaximumBlobNameBytes {
				return nil, nil, ClosingInputsError("closing not run: the name of an output of " + part.PartLabel() + " is over " + strconv.Itoa(MaximumBlobNameBytes) + " bytes")
			}
			bytes += file.Bytes
			inputs = append(inputs, PartInput{Name: name, SHA256: file.SHA256, Executable: file.Executable})
			rows = append(rows, row)
		}
	}
	if bytes > MaximumRunBlobBytes {
		return nil, nil, ClosingInputsError(fmt.Sprintf("closing not run: the parts' outputs are %d bytes, over %d", bytes, MaximumRunBlobBytes))
	}
	return inputs, rows, nil
}

// MovesFiles says whether a run of the recipe moves files between its parts (B140): a part
// declares outputs, or a closing part reads them.
func (r Recipe) MovesFiles() bool {
	return slices.ContainsFunc(r.Parts, func(part Part) bool { return part.Closing || len(part.Outputs) > 0 })
}
