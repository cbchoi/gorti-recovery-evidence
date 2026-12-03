# Portico transfer: same-name rejoin and federation recovery

## What stays the same

Two independent federate JVMs execute the same Java participant source, using
the same FOM bytes and Python driver. The driver checks deterministic model
states, projections, binary tags, callback/clock order and grants. Failure ends
that arm at its first unmet assertion. A successful service return alone does
not count as a completed save or restore. A partial prefix is not an unequal
completed trajectory.

Only the provider, its classpath and connection setup differ. gorti starts a
fresh local server per arm. Portico 2.1.4 runs its RTI components inside the
federate JVMs, with separate TCP loopback ports and the retained transport
configuration of the earlier Portico service tests. The Portico classpath
contains its own IEEE API and provider, a JGroups XML override, and Gson; it
does not load the gorti Java client. These are behavioral, not latency runs.

## Results

| Host JVM encoding | Mode and input | gorti | Portico uninterrupted | Portico recovery attempt |
|---|---|---|---|---|
| MS949 (default) | TAR, NMR; seeds 1516--1518 | Six recovery/reference pairs matched | All six stopped at the first tag comparison at time 1 | Same boundary in all six, before requesting the save |
| ISO-8859-1 (diagnostic) | TAR; seed 1516 | Recovery/reference pair matched | Five RO rounds matched; granted 8, but the required timed callback did not record the two TSO interactions | Two RO rounds matched; save requested at 2, no initiate-save callback at the publisher within 15 s |
| ISO-8859-1 (diagnostic) | NMR; seed 1516 | Recovery/reference pair matched | Five RO rounds matched; first grant was 7, same missing TSO observations | Same save-initiation timeout before rejoin |

In all twelve primary Portico arms the subscriber received the right values,
receive order and grant time. The original attribute tag was `00 00 03 E9`;
the subscriber observed `00 00 03 3F`. The interaction tag was
`00 00 07 D1` and arrived as `00 00 07 3F`. The single-byte diagnostic was
run on both providers without changing either input or oracle. On Portico
neither diagnostic recovery attempt reached subscriber termination,
same-name rejoin, or restoration. There is no Portico post-restore trace or
timing comparison. No verdict on the full requirements is implied.

The archive's `primary/cross-comparison.json` and
`latin1/cross-comparison.json` link each observation to hashes of the arm
report and command transcript. Interrupted attempts were not scored;
`origins.json` identifies the completed sessions used.

## Reproduce

Use the JDK and Python from the recovery README. In PowerShell set `$portico`
to the Portico distribution's `lib/portico.jar`, `$gson` to
`gson-2.14.0.jar`, and `$xml` to the packaged `portico-transport.xml`. Keep
`JAVA_TOOL_OPTIONS` unset for the primary experiment on the reference Windows
host (default Java encoding MS949). From the repository root:

```powershell
python verification/cross-rti/recovery-resume/run.py --provider portico --portico-jar $portico --gson $gson --transport-xml $xml --jdk "$env:JAVA_HOME" --out ../portico-primary --seeds 1516 1517 1518 --modes TAR NMR
```

Run the gorti command in the recovery README with the same seeds and modes
and a new output directory. For the diagnostic only, set
`$env:JAVA_TOOL_OPTIONS='-Dfile.encoding=ISO-8859-1'` in a fresh shell and run
both providers for seed 1516, TAR and NMR, in separate new directories. The
workload and expected bytes, including non-ASCII bytes, are unchanged. A
nonzero driver exit is expected when any arm fails; inspect its result and
commands rather than treating the incomplete comparison as a different
post-restore trajectory. To compare completed run directories:

```powershell
python verification/cross-rti/recovery-resume/compare_runs.py --gorti ../gorti-primary --portico ../portico-primary --out ../primary-comparison.json
```

## Checking the installed binary

The tested Portico JAR has SHA-256
`146dc0a7916b168396c6e595c42aaed0bdc69d64c5c54e728b7cb53fdd94ea84`.
The following commands inspect that binary; they do not invoke a service.

```powershell
javap -classpath $portico -c -p org.portico.lrc.services.object.msg.UpdateAttributes org.portico.lrc.services.object.msg.SendInteraction org.portico.utils.messaging.PorticoMessage
javap -classpath $portico -c -p org.portico.impl.hla1516e.Rti1516eAmbassador
javap -classpath $portico -c -p org.portico.impl.hla1516e.handlers.ReceiveInteractionCallbackHandler
```

The first two message types serialize the tag through `bytesToString` and
`writeUTF`, then `readUTF` and `String.getBytes()`. The byte-to-string helper
uses `new String(byte[])` without a charset. This explains why the platform
encoding can affect binary tags. In the Java 1516e ambassador the untimed
`requestFederationSave(String)` calls `featureNotSupported` and returns.
The receive handler contains calls to the untimed and timed-without-retraction-
handle overloads but no call to the timed-with-handle overload recorded by the
common TSO test. This last observation describes Java callback dispatch, not
proof of network packet loss. None of these inspections is a verdict on other
bindings or other Portico builds.
