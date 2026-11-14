# Interview prep

Three questions per checkpoint, with short answers I should be able to give without notes.

## Phase 0: Scaffold

**Q: Why capture raw messages at all if you normalize them anyway?**
Normalization code changes and has bugs. With every raw message stored alongside its receive timestamp, I can fix a parser or a quality check and rebuild every table exactly, instead of losing the history the bug touched. It's also what makes the live vs replay determinism check possible.

**Q: Why pin Python and commit `uv.lock`?**
So my laptop, CI and the Docker image on the VM run the same interpreter and the same dependency versions. If a benchmark or determinism check differs between machines, a library version shouldn't be one of the explanations.

**Q: Why does CI never touch the network?**
Exchange feeds are live and non-deterministic, and exchanges can rate-limit or geo-block CI runners. Tests run on small real messages captured once and saved as fixtures, so a CI failure means my code changed, not the market or the exchange's mood.
