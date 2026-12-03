# Whole-federation recovery after same-name rejoin

Can a fresh subscriber resume the original exchange without subscribing again?
One local gorti server hosts two Java federates. A publishes an object with two
attributes and two interaction classes. B subscribes to one attribute and one
interaction. All model traffic uses the Java RTI API; the driver supplies model
inputs, schedules calls, and reads observations through the process pipes.

## Experiment

1. Advance A and B through times 1 and 2. At each step A updates both attributes
   and sends both interaction classes. B must receive only the subscribed items.
2. In the recovery arm both participants save at 2. They then process a different
   input at time 4. Kill B without resigning; keep A and the server running.
   Start another JVM and join as B with the same name and federate type.
3. Request federation restore. Both federates reload their own saved model state
   and wait for the federation-restored callback. Check their clocks (2),
   lookahead (0.5), restore identities and the saved object's name. Neither
   participant repeats its declarations. The reference arm never saves or stops.
4. Replay the same inputs at 3, 4 and 5 in both arms. Check expected model
   states, attribute projection, interaction class, payloads, tags and recipients.
   Check both clocks against the grants; advance to 6 and check for extra data.
5. Enable time-constrained delivery on B. At time 6 send two timestamped Pulse
   interactions for time 7. Neither may arrive before the request. On a request
   for 8, both must arrive before the first grant. TAR grants 8; NMR grants 7,
   then 8 on the next request. The order of two same-time messages is not scored.

The model oracle advances A as `(17 * previous + input) % 1000003`.
B accumulates the visible attribute and the Pulse payload (the attribute plus 7),
and finally the two timed payloads, 71 and 72. The recovery driver checks each
arm against this oracle, then compares the two observed trajectories. It does
not compare process IDs, opaque handles across federations, or wall-clock times.

## Recorded gorti results

| Input seed | Saved A, B | Final A, B in both arms | TAR pair | NMR pair |
|---:|---|---|---|---|
| 1516 | 2047, 4346 | 87755, 436577 | match | match |
| 1517 | 3718, 7858 | 273120, 830424 | match | match |
| 1518 | 2023, 4268 | 50526, 357423 | match | match |

Each of the six recovery runs matched its uninterrupted reference on three
post-restore RO reflections, three RO interactions and two TSO interactions.
The [recorded summaries and hashes](reference-results.json) identify the exact
sources, client, server, FOM and arm reports. This is a correctness comparison,
not a recovery-time or failure-rate estimate. It tests subscriber-process loss
on one host with no queued data at save; it does not simulate server restart,
network partition, or restoration of in-flight messages. This table is the
original gorti session; see [the separate transfer record](portico-comparison.md).

## Reproduce

From the repository root, use Go, Maven, a JDK with Java 11 support, and Python
3.8+. Supply a new output directory; existing results are never overwritten.
For Windows PowerShell:

```powershell
go build -o rtid-recovery.exe ./rti/cmd/rtid
mvn -f javasdk/pom.xml -DskipTests install
mvn -f javasdk/client/pom.xml dependency:build-classpath "-Dmdep.outputFile=target/recovery-deps.txt"
python verification/cross-rti/recovery-resume/run.py --rtid ./rtid-recovery.exe --client-jar javasdk/client/target/gorti-java-client-0.1.0-SNAPSHOT.jar --deps javasdk/client/target/recovery-deps.txt --out ../gorti-recovery-run --jdk "$env:JAVA_HOME"
```

Use an absolute server path if the executable is not on the search path. On
Linux use an absolute path to the Linux server binary and native Maven
classpath. Omit `--jdk` to use `java` and `javac` on the search path. The
reported runs used Windows and JDK 11.

The top-level `comparison.json` gives one verdict per pair. Each arm's
`result.json` contains the inputs, received events, clock grants and states.
In the recovery arms it also records the discarded branch, old and new process
IDs, and restored values. `commands.jsonl` retains the order of driver
commands and responses. Per-role model checkpoints and the server save bundle
have different responsibilities; the RTI does not serialize application models.
