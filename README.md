# bam.consensus

The Raft port and write authorization for bamtk, from the Agent-Evaluated Raft design (BryanApellanes/threeheadz-tracker#95).

| Project | Namespace | Holds |
|---|---|---|
| `bam.consensus` | `Bam.Consensus` | The Raft port (BryanApellanes/bamtk#523) |
| `bam.consensus.authorization` | `Bam.Consensus.Authorization` | Write authorization records (BryanApellanes/bamtk#522) |
| `bam.consensus.tests` | `Bam.Consensus.Tests` | bam.test unit tests |

`bam.consensus` must not reference `bam.consensus.authorization`, and nothing here references `Bam.Net.*`. A unit test checks both.

## Building

This repository builds as a bamtk submodule at `submodules/bam.consensus`: the tests reference `bam.test` and `bam.console` as sibling submodules. From a bamtk checkout, `bash run-tests.sh` runs these tests with the rest. CI (`.github/workflows/ci.yml`) uses bamtk's shared `framework-test.yml`, which rebuilds that layout from the commits bamtk records.

Work branch and default branch: `bam_consensus`. Every change goes through a pull request.
