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

// PartFiles are the files of a split run's part (B140): a part's run declares Outputs, a
// follower's (B168) and the closing part's run are given Inputs. A run that is none of these has
// none. Prepares marks the run of a part that others need: its outputs are theirs alone.
type PartFiles struct {
	Outputs  []string    `json:"outputs,omitempty"`
	Inputs   []PartInput `json:"inputs,omitempty"`
	Prepares bool        `json:"prepares,omitempty"`
	// Needs marks a follower's run (B168): the parts whose files it must be given. Without them
	// it is not the run its command says, so it is never one without them.
	Needs []string `json:"needs,omitempty"`
}

// Unfed is the first needed part of whose files the run is given none, false when it has some of
// each.
func (f PartFiles) Unfed() (string, bool) { return unfed(f.Needs, f.Inputs) }

func unfed(needs []string, inputs []PartInput) (string, bool) {
	for _, need := range needs {
		if !slices.ContainsFunc(inputs, func(input PartInput) bool { return strings.HasPrefix(input.Name, need+"/") }) {
			return need, true
		}
	}
	return "", false
}

// PartInput is one file a follower or a closing part is given: its name below the inputs directory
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
func (f PartFiles) None() bool { return len(f.Outputs) == 0 && len(f.Inputs) == 0 && len(f.Needs) == 0 }

// Policy is the execution policy a run with these files is recorded and looked up under (B74,
// B140): the policy and what the run declares or is given, hashed. A run that stores other files,
// or is given other bytes, is never answered from this one. A run without files keeps the policy.
func (f PartFiles) Policy(policy string) string {
	if f.None() || policy == "" {
		return policy
	}
	sorted := PartFiles{Outputs: slices.Sorted(slices.Values(f.Outputs)), Inputs: slices.Clone(f.Inputs), Needs: slices.Sorted(slices.Values(f.Needs))}
	slices.SortFunc(sorted.Inputs, func(left, right PartInput) int { return strings.Compare(left.Name, right.Name) })
	encoded, err := json.Marshal(sorted)
	if err != nil {
		panic("model: encode a part's files: " + err.Error()) // strings and booleans only
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(append([]byte(policy+" files "), encoded...)))
}

// ClosingInputName is the name of a part's file as a follower or the closing part is given it.
func ClosingInputName(part Run, name string) string {
	if part.Shard.Total != 0 {
		return part.Part + "/" + strconv.Itoa(part.Shard.Index) + "/" + name
	}
	return part.Part + "/" + name
}

// Policy is the execution policy the run is recorded and looked up under: the executor's, marked
// with the run's shard (B137) and files (B140).
func (r Run) Policy(executors string) string { return r.Files.Policy(r.Shard.Policy(executors)) }

// PartInputsError is why the outputs of parts cannot be given to a follower or the closing part
// (B140, B168): the summary the split run ends errored with.
type PartInputsError string

func (r PartInputsError) Error() string { return string(r) }

// ClosingInputs are the files the closing part is given of its sibling parts' files (B140), in
// the parts' order and by name, and the rows its run holds them under; those of a preparing part
// are its followers' alone (B168). files are bounded as a whole, whosever they are.
func ClosingInputs(parts []Run, files map[uuid.UUID][]RunBlob) ([]PartInput, []RunBlob, error) {
	given := slices.DeleteFunc(slices.Clone(parts), func(part Run) bool { return part.Files.Prepares })
	return partInputs(ClosingPartName, given, files)
}

// FollowerInputs are the files a follower of that name is given of the parts it needs (B168), as
// ClosingInputs answers them. wanted are the runs the split run gives those parts, each at its
// commit and tree; files are taken only from the green run among parts that is one of them, and
// only when they are all its record names (FilesManifest; an answered run's is its source's),
// else none are given. files are those of the needed parts.
func FollowerInputs(follower string, wanted, parts []Run, files map[uuid.UUID][]RunBlob) ([]PartInput, []RunBlob, error) {
	needed := make([]Run, 0, len(wanted))
	for _, want := range wanted {
		index := slices.IndexFunc(parts, ofPart(want.Part))
		if index < 0 || !preparedFor(want, parts[index]) {
			return nil, nil, PartInputsError(SummaryLine(follower + " not run: the files of " + want.Part + " are not this run's"))
		}
		part := parts[index]
		part.Files.Outputs = want.Files.Outputs // each declared one is owed
		needed = append(needed, part)
	}
	return partInputs(follower, needed, files)
}

// GivenWhole says why the follower's run, which needs the parts of those names, was not given
// all they ended with, nil when it was: each file by name, hash and executable flag. parts are its
// split run's, files those of the needed ones.
func (r Run) GivenWhole(needs []string, parts []Run, files map[uuid.UUID][]RunBlob) error {
	needed := slices.DeleteFunc(slices.Clone(parts), func(part Run) bool { return !slices.Contains(needs, part.Part) })
	inputs, _, err := partInputs(r.Part, needed, files)
	if err != nil {
		return err
	}
	if len(needed) != len(needs) || !sameInputs(inputs, r.Files.Inputs) {
		return PartInputsError(SummaryLine(r.Part + " not run: it was not given all the files of " + strings.Join(needs, " and ")))
	}
	return nil
}

// ClosingGivenWhole says why the closing part's run was not given what its split run's parts
// ended with (ClosingInputs), nil when it was. parts are the split run's, the closing one among
// them or not, files those of the giving ones.
func (r Run) ClosingGivenWhole(parts []Run, files map[uuid.UUID][]RunBlob) error {
	giving := slices.DeleteFunc(slices.Clone(parts), func(part Run) bool { return part.Part == r.Part })
	inputs, _, err := ClosingInputs(giving, files)
	if err != nil {
		return err
	}
	if !sameInputs(inputs, r.Files.Inputs) {
		return PartInputsError("closing not run: it was not given all the files of the parts")
	}
	return nil
}

// sameInputs says whether both name the same files, each by name, hash and executable flag.
func sameInputs(want, got []PartInput) bool {
	byName := func(left, right PartInput) int { return strings.Compare(left.Name, right.Name) }
	return slices.Equal(slices.SortedFunc(slices.Values(want), byName), slices.SortedFunc(slices.Values(got), byName))
}

// preparedFor says whether got is the green and merged run of want: of the same split run, with its command,
// timeout and image, at its commit and tree.
func preparedFor(want, got Run) bool {
	return want.ParentRun != nil && got.ParentRun != nil && *want.ParentRun == *got.ParentRun &&
		mergedGreen(got) && declaredAs([]Run{want}, []Run{got}) &&
		want.Commit == got.Commit && want.Tree == got.Tree
}

// partInputs are the files of parts, each green, as taker is given them. A set over a bound is
// refused whole, never cut, and so is one of a part that declares outputs whose files are not all
// its record names (FilesManifest; an answered run's is its source's): taker would judge without
// one the record lost, or by another.
func partInputs(taker string, parts []Run, files map[uuid.UUID][]RunBlob) ([]PartInput, []RunBlob, error) {
	var inputs []PartInput
	var rows []RunBlob
	var bytes int64
	refused := func(why string) error { return PartInputsError(SummaryLine(taker + " not run: " + why)) }
	count := 0
	for _, part := range parts {
		count += len(files[part.ID])
	}
	// before any output is looked for: files over the bound are read cut off
	if count > MaximumClosingInputs {
		return nil, nil, refused("the parts' outputs are over " + strconv.Itoa(MaximumClosingInputs) + " files")
	}
	for _, part := range parts {
		held := slices.Clone(files[part.ID])
		if pattern, unwritten := part.Files.Unwritten(held); unwritten {
			return nil, nil, refused("the record holds no file of the output " + pattern + " of " + part.PartLabel())
		}
		if len(part.Files.Outputs) > 0 && FilesManifest(held) != part.FilesManifest {
			return nil, nil, refused("the record holds other files of " + part.PartLabel() + " than it ended with")
		}
		slices.SortFunc(held, func(left, right RunBlob) int { return strings.Compare(left.Name, right.Name) })
		for _, file := range held {
			name := ClosingInputName(part, file.Name)
			row := file
			row.Name = ClosingInputsDirectory + "/" + name
			if len(row.Name) > MaximumBlobNameBytes {
				return nil, nil, refused("the name of an output of " + part.PartLabel() + " is over " + strconv.Itoa(MaximumBlobNameBytes) + " bytes")
			}
			bytes += file.Bytes
			inputs = append(inputs, PartInput{Name: name, SHA256: file.SHA256, Executable: file.Executable})
			rows = append(rows, row)
		}
	}
	if bytes > MaximumRunBlobBytes {
		return nil, nil, refused(fmt.Sprintf("the parts' outputs are %d bytes, over %d", bytes, MaximumRunBlobBytes))
	}
	return inputs, rows, nil
}

// MovesFiles says whether a run of the recipe moves files between its parts (B140): a part
// declares outputs, or a closing part reads them.
func (r Recipe) MovesFiles() bool {
	return slices.ContainsFunc(r.Parts, func(part Part) bool { return part.Closing || len(part.Outputs) > 0 })
}
