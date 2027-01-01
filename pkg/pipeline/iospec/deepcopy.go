package iospec

import "slices"

// DeepCopyInto copies in into out.
func (in *Input) DeepCopyInto(out *Input) {
	*out = *in
	out.Read = in.Read.DeepCopy()
}

// DeepCopy returns a deep copy of in.
func (in *Input) DeepCopy() *Input {
	if in == nil {
		return nil
	}
	out := new(Input)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies in into out.
func (in *Read) DeepCopyInto(out *Read) { *out = *in }

// DeepCopy returns a deep copy of in.
func (in *Read) DeepCopy() *Read {
	if in == nil {
		return nil
	}
	out := new(Read)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies in into out.
func (in *Output) DeepCopyInto(out *Output) {
	*out = *in
	out.Write = in.Write.DeepCopy()
	out.PartitionBy = slices.Clone(in.PartitionBy)
	out.ClusterBy = slices.Clone(in.ClusterBy)
	out.Columns = slices.Clone(in.Columns)
}

// DeepCopy returns a deep copy of in.
func (in *Output) DeepCopy() *Output {
	if in == nil {
		return nil
	}
	out := new(Output)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies in into out.
func (in *Write) DeepCopyInto(out *Write) {
	*out = *in
	out.Key = slices.Clone(in.Key)
}

// DeepCopy returns a deep copy of in.
func (in *Write) DeepCopy() *Write {
	if in == nil {
		return nil
	}
	out := new(Write)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies in into out.
func (in *PartitionField) DeepCopyInto(out *PartitionField) { *out = *in }

// DeepCopy returns a deep copy of in.
func (in *PartitionField) DeepCopy() *PartitionField {
	if in == nil {
		return nil
	}
	out := new(PartitionField)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies in into out.
func (in *Column) DeepCopyInto(out *Column) { *out = *in }

// DeepCopy returns a deep copy of in.
func (in *Column) DeepCopy() *Column {
	if in == nil {
		return nil
	}
	out := new(Column)
	in.DeepCopyInto(out)
	return out
}
