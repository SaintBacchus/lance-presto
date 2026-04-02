# Lance Presto Connector

Lance connector for Presto (Facebook Presto / PrestoDB).

## Build

```bash
mvn clean package -DskipTests
```

## Install

Copy the built JAR and its dependencies to `<presto-home>/plugin/lance/`.

## Configuration

Create `etc/catalog/lance.properties`:

```properties
connector.name=lance
lance.impl=dir
lance.root=/path/to/warehouse
lance.single_level_ns=true
```

### Configuration Properties

| Property | Description | Default |
|---|---|---|
| `lance.impl` | Namespace implementation: `dir`, `rest`, or full class name | `dir` |
| `lance.root` | Root path for directory namespace | - |
| `lance.single_level_ns` | Use single-level namespace with virtual `default` schema | `false` |
| `lance.parent` | Parent namespace prefix (use `$` as delimiter) | - |
| `lance.read_batch_size` | Rows per batch during reads | `8192` |
| `lance.max_rows_per_file` | Max rows per Lance file | `1000000` |
| `lance.write_batch_size` | Rows to batch before writing | `10000` |

## Usage

```sql
-- List schemas
SHOW SCHEMAS FROM lance;

-- List tables
SHOW TABLES FROM lance.default;

-- Query
SELECT * FROM lance.default.my_table LIMIT 10;

-- Create table
CREATE TABLE lance.default.new_table AS SELECT * FROM other_table;

-- Insert
INSERT INTO lance.default.my_table SELECT * FROM source;
```
