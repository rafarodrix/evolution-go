# Interactive message preparation

Button replies must carry nonempty unique callback IDs. Unsupported types are rejected before connection or upload. Lists reserve explicit row IDs across all sections and generate deterministic unique IDs for omitted values. Random message secret failures abort preparation.

The existing message envelopes and whatsmeow pin remain unchanged. Native Flow and list rendering need client qualification; these checks do not prove rendering compatibility. Connection lifecycle coordination remains a separate unfinished task. No production change or test execution is implied.
