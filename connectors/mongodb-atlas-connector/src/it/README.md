# Atlas CDC integration tests

Run the Atlas module against an isolated MongoDB 6.0+ replica set or a dedicated Atlas test database.
Set `CONNECTOR_IT_ATLAS_URI` through the local secret manager. The URI must include the test database.
The fixture creates and drops only its randomly named collections, enables pre-images on them and
uses a database change stream. Never put a URI in the command line or a test report.

```sh
mvn -B -ntp -pl connectors/mongodb-atlas-connector -am verify \
  -DskipITs=false -Dit.test=MongodbAtlasConnectorIT -Dfailsafe.failIfNoSpecifiedTests=false
```

* CI leases a DBForge replica set to check the Atlas registration, cold probes, per-collection
  overrides, a stalled handshake and actual stream delivery before and after a pre-image change.
  Record managed Atlas runs separately.
* For the restricted-reader case set `CONNECTOR_IT_ATLAS_LIMITED_URI` to a second account on the
  same database with find and changeStream privileges and no database-wide listCollections grant.
  Atlas can expose metadata for an exact collection name to this role. The test verifies both
  the database-wide denial and what the role can read for the selected collection. Without the
  second URI the test is skipped.
* The default run requires determinate metadata evidence. For a separate timeout control on a
  known high-latency endpoint, add `-Dconnector.it.expectMetadataTimeout=true`. That run requires
  UNKNOWN from cold probes and still checks the real UPDATE and DELETE events. It cannot establish
  the determinate metadata case.
