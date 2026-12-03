# Same-name rejoin and federation recovery: gorti and Portico

This repository contains the Java federate, runner, inputs and individual
execution reports for a two-federate recovery experiment. It accompanies the
SoftwareX manuscript on gorti. It is a test of specific observable service
behavior, not a benchmark or an RTI certification.

| Experiment | gorti | Portico 2.1.4, Java |
|---|---|---|
| [Primary: three input seeds, TAR and NMR](primary/cross-comparison.json) | All six recovery runs matched their uninterrupted controls. | All 12 executions stopped on binary-tag equality at time 1, before save. |
| [Encoding diagnostic: seed 1516, TAR and NMR](latin1/cross-comparison.json) | Both pairs matched. | Both recovery attempts stopped waiting for the publisher's initiate-save callback at time 2. Neither reached replacement or restore. In the uninterrupted controls the expected first grant arrived but the tested timed callback did not record the two interactions. |

Both providers used the same FOM, Java participant, inputs and assertions.
The diagnostic changed the JVM default encoding from MS949 to ISO-8859-1 on
both sides; it did not change the tag bytes or relax the oracle. No queued
messages were present at the checkpoint. The two timestamped interactions
were sent later.

**Inspect a result.** Open an arm's `result.json` for model states, grants and
the first unmet assertion. Its `commands.jsonl` gives the ordered commands,
responses and process identities. Compare, for example, the diagnostic TAR
[gorti recovery](latin1/gorti/TAR-1516-restore/result.json) with the
[Portico attempt](latin1/portico/TAR-1516-restore/result.json).
[origins.json](origins.json) identifies the selected sessions; interrupted and
duplicate attempts are not additional observations.

**Reproduce.** Copy [overlay/](overlay/) into the corresponding paths of a
[gorti checkout](https://github.com/cbchoi/gorti). Start with the
[workload and gorti instructions](overlay/verification/cross-rti/recovery-resume/README.md)
and the [Portico commands and binary inspection](overlay/verification/cross-rti/recovery-resume/portico-comparison.md).
Use the [TCP configuration](portico-transport.xml) from this repository and
obtain the RTI binaries separately. Each provider's environment record
identifies the actual JDK, FOM, runner and tested binary hashes; rebuilding a
different revision does not identify it as the measured binary.

**Verify the published data.** From this repository root, run
`python verify.py`. It checks the published file hashes and regenerates both
comparisons without either RTI. [SHA256.json](SHA256.json) retains the
original and public digests. Only local file paths in arm reports and the
corresponding hash references in comparison summaries were changed. Command
transcripts and outcomes are unchanged. JVMs, RTI binaries, RTI persistence
bundles, standards texts, reviewer worksheets and student materials are not
distributed.

The gorti source files retain [their license](LICENSE.gorti).
[Portico](https://github.com/openlvc/portico) supplied the JGroups template
used for the TCP transport configuration; its [license](LICENSE.portico) is
provided separately.
