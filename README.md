# beacon-odv

A [Beacon](https://github.com/maris-development/beacon) plugin for the ODV (Ocean Data View) spreadsheet file format.
The plugin reads ODV files. It also writes ODV archives with `COPY ... TO`.

Beacon marks plugins as beta. The plugin format and the SDK can change in a new Beacon release.

## What the plugin adds

| The plugin adds | Name |
| --- | --- |
| A file format for `STORED AS`, `CREATE EXTERNAL TABLE` and `COPY ... TO` | `odv` |
| A table function that reads ODV files | `read_odv` |
| A table function that gives the columns of ODV files | `read_odv_schema` |

## Install the plugin

An admin installs the plugin from a GitHub release:

```sql
INSTALL odv FROM 'github:maris-development/beacon-odv@v0.1.0'
```

Beacon downloads the archive for its own platform, checks it against `SHA256SUMS` and loads it.
`BEACON_PLUGINS=odv=github:maris-development/beacon-odv@v0.1.0` installs the plugin at server start.
`SELECT * FROM beacon.system.plugins` shows the installed plugins. `UNINSTALL odv` removes the plugin.

The plugin needs Beacon `2.1.0-rc4` or a later `2.x` version with DataFusion 55.

## Read ODV files

Make an external table with `STORED AS ODV`:

```sql
CREATE EXTERNAL TABLE stations STORED AS ODV LOCATION 'odv/*.txt';
SELECT * FROM stations;
```

The plugin also adds two table functions:

| Function | Result |
| --- | --- |
| `read_odv(['odv/*.txt'])` | The rows of the files |
| `read_odv_schema(['odv/*.txt'])` | The columns of the files |

The plugin reads compressed files too. It finds the compression from the file extension:

| Extension | Compression |
| --- | --- |
| `.gz` | gzip |
| `.bz2` | bzip2 |
| `.xz` | xz |
| `.zst`, `.zstd` | zstd |

### Columns

- The reader removes the units from a column name. `Longitude [degrees_east]` becomes `Longitude`.
- A quality flag column `QV:<schema>` after a column `X` becomes `X_qc`.
- The reader adds one text column `<column>.<key>` for each metadata item of a column, for example `Longitude.units`.

## Write ODV files

`COPY ... TO ... STORED AS ODV` writes one zip archive. This example writes the test file of this repository:

```sql
CREATE EXTERNAL TABLE stations STORED AS ODV LOCATION 'odv/test_file.txt';

COPY (SELECT * FROM stations)
TO 'output/stations.zip'
STORED AS ODV
OPTIONS (
  'KEY_COLUMN'       'LOCAL_CDI_ID',
  'LONGITUDE_COLUMN' 'Longitude',
  'LATITUDE_COLUMN'  'Latitude',
  'DEPTH_COLUMN'     'Depth',
  'TIME_COLUMN'      'yyyy-mm-ddThh:mm:ss.sss',
  'DATA_COLUMNS'     'ITS-90 water temperature, Water body salinity'
);
```

The result of `COPY` is the number of rows. The archive has these files:

| Archive entry | Contents |
| --- | --- |
| `profile.txt` | Profile data |
| `timeseries.txt` | Time series data |
| `trajectories.txt` | Trajectory data |
| `errors.txt` | Rows that the writer cannot classify |

### Write options

Set the write options in `OPTIONS`. This example sets every option. The column names are examples:

```sql
COPY (SELECT * FROM stations)
TO 'output/stations.zip'
STORED AS ODV
OPTIONS (
  'KEY_COLUMN'          'LOCAL_CDI_ID',
  'LONGITUDE_COLUMN'    'Longitude',
  'LATITUDE_COLUMN'     'Latitude',
  'DEPTH_COLUMN'        'Depth',
  'TIME_COLUMN'         'yyyy-mm-ddThh:mm:ss.sss',
  'DATA_COLUMNS'        'Temperature, Salinity',
  'META_COLUMNS'        'Station, Type, EDMO_code',
  'FEATURE_TYPE_COLUMN' 'featureType',
  'QF_SCHEMA'           'SEADATANET',
  'COMPRESSION'         'deflate',
  'ARCHIVING'           'zip_std',
  'UNITS::Depth'                    'm',
  'UNITS::Temperature'              'degrees C',
  'COMMENT::Temperature'            'ITS-90 water temperature',
  'SIGNIFICANT_DIGITS::Temperature' '3',
  'QF_COLUMN::Temperature'          'Temperature_qc',
  'UNITS::Salinity'                 'PSU',
  'SIGNIFICANT_DIGITS::Salinity'    '4',
  'QF_COLUMN::Salinity'             'Salinity_qc'
);
```

All options are optional. An option that you leave out gets its default.
Option keys are not case-sensitive.

| Option | Default | Value |
| --- | --- | --- |
| `KEY_COLUMN` | `Cruise` | The column that identifies a cruise or deployment |
| `LONGITUDE_COLUMN` | `Longitude [degrees east]` | The longitude column |
| `LATITUDE_COLUMN` | `Latitude [degrees north]` | The latitude column |
| `DEPTH_COLUMN` | `Depth [m]` | The depth or pressure column |
| `TIME_COLUMN` | `yyyy-MM-ddTHH:mm:ss.SSS` | The time column |
| `DATA_COLUMNS` | none | The data columns, separated by commas |
| `META_COLUMNS` | none | The metadata columns, separated by commas |
| `FEATURE_TYPE_COLUMN` | none | A column that sets the ODV type of each row |
| `QF_SCHEMA` | `SEADATANET` | The quality flag schema |
| `COMPRESSION` | `deflate` | `stored`, `deflate` or `zstd` |
| `ARCHIVING` | `zip_std` | `zip_std` or `zip_deflate` |

### Column options

Column options have the key `<option>::<column>`, as the column options of the DataFusion Parquet writer.
They apply to the longitude, latitude, depth and time columns, and to the data and metadata columns:

| Option | Value |
| --- | --- |
| `UNITS::<column>` | The units of the column |
| `COMMENT::<column>` | A comment for the ODV header |
| `SIGNIFICANT_DIGITS::<column>` | The number of significant digits, a whole number |
| `QF_COLUMN::<column>` | The quality flag column of the column |

Beacon makes all option keys lower case. So the plugin finds the `<column>` of a column option without regard to case.
Beacon drops an option key that contains a dot. For a column name with a dot, write `format.` before the key, for example `'format.UNITS::Depth.raw'`.

The plugin gives an error for:

- an unknown option
- a column option for a column that is not in a column option or a column list
- a `SIGNIFICANT_DIGITS` value that is not a whole number
- a column option that matches two columns that differ only in case

Without options, the writer finds the options from the column names, with the defaults above.
A table read from an ODV file has the time column `yyyy-mm-ddThh:mm:ss.sss`.
So set `TIME_COLUMN` and the other column options when you write data that came from ODV files.

### Archive entries

The writer sorts the rows by the key column, the time column and the depth column.

The writer puts each group of rows with the same key in one archive entry:

- Changing position and time, fixed depth: `trajectories.txt`
- Fixed position and depth, changing time: `timeseries.txt`
- Fixed position and time, changing depth: `profile.txt`
- Changing position, time and depth: `errors.txt`
- A group with no change: `profile.txt`

So use a key column that identifies one station or one profile, for example `LOCAL_CDI_ID`.
A cruise key often puts all rows in `errors.txt`. Or set `FEATURE_TYPE_COLUMN`.
Its values are `profile`, `timeSeries`, `trajectory`, `trajectoryProfile` or `timeSeriesProfile`.

## Limits

- Give `COPY ... TO` a path that ends in `.zip`. For a folder path, Beacon names the archive `<id>.txt`, but the file is a zip archive.
- The query output of the Beacon API does not use this plugin. It uses the built-in ODV writer of Beacon.
- The plugin registers the file extension `txt`. So `STORED AS TXT` also reads ODV.
- The built-in Beacon function `read_odv_ascii` has the name `read_odv` in this plugin.
- The reader does not check that a `.txt` file is ODV. A file that is not ODV can give a table with strange columns.

## How the plugin works

The plugin comes from the [beacon-plugin-template](https://github.com/maris-development/beacon-plugin-template).
It has two parts:

| Part | File | Contents |
| --- | --- | --- |
| Manifest | `beacon-plugin.toml` | The name, the version and the supported Beacon versions |
| Native library | `native/` | A Rust crate on `beacon-plugin-sdk` that exports the `odv` file format |

`native/Cargo.toml` pins the SDK to the Beacon tag `v2.1.0-rc4`. The tag fixes the SDK ABI and the DataFusion version.
Beacon refuses a plugin with a different SDK ABI or DataFusion major version.
So build the plugin with the SDK of the Beacon version that runs it.

The ODV code comes from Beacon `v2.1.0-rc4` (`beacon-db/beacon-file-formats/beacon-arrow-odv`).
The plugin code is in these files:

| File | Contents |
| --- | --- |
| `native/src/format.rs` | The `odv` format: schema, read, write and upload |
| `native/src/options.rs` | The parser for the write options |
| `native/src/reader.rs` | The ODV reader from Beacon |
| `native/src/writer.rs` | The ODV writer from Beacon |

## Build and test

Run the unit tests:

```bash
cargo test --manifest-path native/Cargo.toml
```

### Test on a local Beacon server

1. Build the Linux library. On a Mac with Apple silicon, build it in Docker:

   ```bash
   docker run --rm -v "$PWD":/src -v "$PWD/target-linux":/target -e CARGO_TARGET_DIR=/target rust:1-bookworm cargo build --release --locked --manifest-path /src/native/Cargo.toml
   ```

2. Pack the archive. Set `--target` to the platform of the server:

   ```bash
   python3 scripts/package-plugin.py . --out dist --library target-linux/release/libodv_native.so --target aarch64-unknown-linux-gnu
   ```

3. Copy `native/testdata/test_file.txt` to `datasets/odv/`. Start Beacon with the `dist` folder and the `datasets` folder:

   ```bash
   docker run -d --name beacon -p 5001:5001 -v ./dist:/plugins:ro -v ./datasets:/beacon/data/datasets -e BEACON_ADMIN_USERNAME=admin -e BEACON_ADMIN_PASSWORD=<password> ghcr.io/maris-development/beacon:v2.1.0-rc4
   ```

4. Install the archive and run a query:

   ```sql
   INSTALL odv FROM 'file:///plugins/odv-0.1.0-df55-aarch64-unknown-linux-gnu.tar.gz';
   SELECT name, status, error FROM beacon.system.plugins;
   SELECT count(*) FROM read_odv(['odv/test_file.txt']);
   ```

Run `UNINSTALL odv` before you install a new build.

### Release

Set `plugin.version` in `beacon-plugin.toml`, commit and push a tag `v<version>`.
The release workflow builds the archives for Linux, macOS and Windows.
It uploads the archives and `SHA256SUMS` to the GitHub release.

## License

Apache-2.0. See [LICENSE](LICENSE).
