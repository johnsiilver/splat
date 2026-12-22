package pooled

// PoisonByte is the value that a clawpoison build writes into each released buffer. A view kept past Release then
// reads PoisonByte instead of the next owner's bytes.
const PoisonByte = 0x58
