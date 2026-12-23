import BunDatabase from "bun:sqlite";
import { rm } from "node:fs/promises";
import { createClient } from "@libsql/client";
import { CockroachDbContainer, type StartedCockroachDbContainer } from "@testcontainers/cockroachdb";
import { MySqlContainer, type StartedMySqlContainer } from "@testcontainers/mysql";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { type ConnectionOptions, createConnection } from "mysql2/promise";
import { Client } from "pg";
import type { Database as DatabaseApi } from "../../src";
import { Database } from "../../src";
import BunSqliteAdaptor from "../../src/adaptors/bun-sqlite";
import CockroachAdaptor from "../../src/adaptors/cockroach";
import MariaDbAdaptor from "../../src/adaptors/mariadb";
import MysqlAdaptor from "../../src/adaptors/mysql";
import PostgresAdaptor from "../../src/adaptors/postgres";
import TursoAdaptor from "../../src/adaptors/turso";

interface SharedTestDatabases {
  postgres: string;
  cockroach: string;
  mysql: ConnectionOptions;
  mariadb: ConnectionOptions;
}

// Only the parent runner owns these disposable containers. Each test still gets its own database.
const sharedDatabases: Partial<SharedTestDatabases> | undefined = process.env.ZODBASE_TEST_DATABASES
  ? JSON.parse(process.env.ZODBASE_TEST_DATABASES)
  : undefined;

export interface TestDatabaseContext {
  db: DatabaseApi;
  connect?(): Promise<TestDatabaseContext>;
  close(): Promise<void>;
}

export interface TestDatabaseFactory {
  /** The database: what tests that expect one database's behaviour compare. */
  name: string;
  /** Whether its driver is given ready or opened lazily, as production connects. */
  connection: "ready" | "lazy";
  create(): Promise<TestDatabaseContext>;
}

/** A driver ready to use, or the same one opened lazily, as production connects. */
const driverOptions = <TDriver>(driver: TDriver, lazy: boolean) =>
  lazy ? { driver: async () => driver, lazy: true as const } : { driver };

const createBunSqliteDatabase = async (lazy = false): Promise<TestDatabaseContext> => {
  const driver = new BunDatabase(":memory:");
  return {
    db: new Database({
      adaptor: new BunSqliteAdaptor(driverOptions(driver, lazy)),
    }),
    async close() {
      driver.close();
    },
  };
};

const createTursoDatabase = async (lazy = false): Promise<TestDatabaseContext> => {
  const databasePath = `/tmp/zodbase_${crypto.randomUUID()}.db`;
  const driver = createClient({ url: `file:${databasePath}` });
  return {
    db: new Database({ adaptor: new TursoAdaptor(driverOptions(driver, lazy)) }),
    async close() {
      driver.close();
      await Promise.all([
        rm(databasePath, { force: true }),
        rm(`${databasePath}-shm`, { force: true }),
        rm(`${databasePath}-wal`, { force: true }),
      ]);
    },
  };
};

const createPostgresDatabase = async (lazy = false): Promise<TestDatabaseContext> => {
  const uri = sharedDatabases?.postgres ?? postgresContainer?.getConnectionUri();
  if (!uri) {
    throw new Error("PostgreSQL test container has not been started");
  }

  const databaseName = `zodbase_${crypto.randomUUID().replaceAll("-", "")}`;
  const adminClient = new Client({ connectionString: uri });
  await adminClient.connect();
  await adminClient.query(`CREATE DATABASE "${databaseName}"`);
  await adminClient.end();

  const connectionUrl = new URL(uri);
  connectionUrl.pathname = `/${databaseName}`;
  const driver = new Client({ connectionString: connectionUrl.toString() });
  await driver.connect();

  return {
    db: new Database({
      adaptor: new PostgresAdaptor(driverOptions(driver, lazy)),
    }),
    async connect() {
      const connection = new Client({ connectionString: connectionUrl.toString() });
      await connection.connect();
      return {
        db: new Database({ adaptor: new PostgresAdaptor({ driver: connection }) }),
        close: () => connection.end(),
      };
    },
    async close() {
      await driver.end();
      const cleanupClient = new Client({ connectionString: uri });
      await cleanupClient.connect();
      await cleanupClient.query(`DROP DATABASE IF EXISTS "${databaseName}" WITH (FORCE)`);
      await cleanupClient.end();
    },
  };
};

const mysqlOptions = (container: StartedMySqlContainer): ConnectionOptions => ({
  host: container.getHost(),
  port: container.getPort(),
  user: "root",
  password: container.getRootPassword(),
  // MySQL 8 signs in with caching_sha2_password, which needs the server's RSA key over a
  // connection without TLS; these are local test containers, so fetching it is safe.
  allowPublicKeyRetrieval: true,
});

const createMysqlDatabase = async (engine: "mysql" | "mariadb", lazy = false): Promise<TestDatabaseContext> => {
  const container = engine === "mariadb" ? mariadbContainer : mysqlContainer;
  const options = sharedDatabases?.[engine] ?? (container && mysqlOptions(container));
  if (!options) throw new Error("MySQL-compatible test container has not been started");

  const databaseName = `zodbase_${crypto.randomUUID().replaceAll("-", "")}`;
  const adminDriver = await createConnection(options);
  try {
    await adminDriver.query(`CREATE DATABASE \`${databaseName}\``);
  } finally {
    await adminDriver.end();
  }
  const driver = await createConnection({ ...options, database: databaseName });
  return {
    db: new Database({
      adaptor: new (engine === "mariadb" ? MariaDbAdaptor : MysqlAdaptor)(driverOptions(driver, lazy)),
    }),
    async close() {
      await driver.end();
      const cleanupDriver = await createConnection(options);
      try {
        await cleanupDriver.query(`DROP DATABASE IF EXISTS \`${databaseName}\``);
      } finally {
        await cleanupDriver.end();
      }
    },
  };
};

const createCockroachDatabase = async (lazy = false): Promise<TestDatabaseContext> => {
  const uri = sharedDatabases?.cockroach ?? cockroachContainer?.getConnectionUri();
  if (!uri) {
    throw new Error("CockroachDB test container has not been started");
  }

  const databaseName = `zodbase_${crypto.randomUUID().replace(/-/g, "")}`;
  const adminDriver = new Client({ connectionString: uri });
  await adminDriver.connect();
  try {
    await adminDriver.query(`CREATE DATABASE "${databaseName}"`);
  } finally {
    await adminDriver.end();
  }

  const connectionUrl = new URL(uri);
  connectionUrl.pathname = `/${databaseName}`;
  const driver = new Client({ connectionString: connectionUrl.toString() });
  await driver.connect();

  return {
    db: new Database({ adaptor: new CockroachAdaptor(driverOptions(driver, lazy)) }),
    async connect() {
      const connection = new Client({ connectionString: connectionUrl.toString() });
      await connection.connect();
      return {
        db: new Database({ adaptor: new CockroachAdaptor({ driver: connection }) }),
        close: () => connection.end(),
      };
    },
    async close() {
      await driver.end();
      const cleanupDriver = new Client({ connectionString: uri });
      await cleanupDriver.connect();
      await cleanupDriver.query(`DROP DATABASE IF EXISTS "${databaseName}" CASCADE`);
      await cleanupDriver.end();
    },
  };
};

let postgresContainer: StartedPostgreSqlContainer | undefined;
let postgresContainerPromise: Promise<StartedPostgreSqlContainer> | undefined;
let postgresSuiteLeases = 0;
let mysqlContainer: StartedMySqlContainer | undefined;
let mysqlContainerPromise: Promise<StartedMySqlContainer> | undefined;
let mariadbContainer: StartedMySqlContainer | undefined;
let mariadbContainerPromise: Promise<StartedMySqlContainer> | undefined;
let mysqlSuiteLeases = 0;
let cockroachContainer: StartedCockroachDbContainer | undefined;
let cockroachContainerPromise: Promise<StartedCockroachDbContainer> | undefined;
let cockroachSuiteLeases = 0;

// Every container here is disposable, so each keeps its data in memory: creating and dropping a
// database per test otherwise spends most of the run waiting on disk syncs.
export const acquirePostgresTestContainer = async (): Promise<void> => {
  if (sharedDatabases) return;
  postgresSuiteLeases += 1;
  postgresContainerPromise ??= new PostgreSqlContainer("postgres:17-alpine")
    .withTmpFs({ "/var/lib/postgresql/data": "rw" })
    .withCommand(["postgres", "-c", "fsync=off", "-c", "synchronous_commit=off", "-c", "full_page_writes=off"])
    .withStartupTimeout(120_000)
    .start();
  postgresContainer = await postgresContainerPromise;
};

export const releasePostgresTestContainer = async (): Promise<void> => {
  if (sharedDatabases) return;
  postgresSuiteLeases -= 1;
  if (postgresSuiteLeases === 0 && postgresContainer) {
    await postgresContainer.stop();
    postgresContainer = undefined;
    postgresContainerPromise = undefined;
  }
};

export const acquireMysqlTestContainers = async (): Promise<void> => {
  if (sharedDatabases) return;
  mysqlSuiteLeases += 1;
  mysqlContainerPromise ??= new MySqlContainer("mysql:8.4")
    .withDatabase("test")
    .withUsername("test")
    .withUserPassword("test-password")
    .withRootPassword("root-password")
    .withTmpFs({ "/var/lib/mysql": "rw" })
    .withStartupTimeout(120_000)
    .start();
  mariadbContainerPromise ??= new MySqlContainer("mariadb:11.8")
    .withDatabase("test")
    .withUsername("test")
    .withUserPassword("test-password")
    .withRootPassword("root-password")
    .withTmpFs({ "/var/lib/mysql": "rw" })
    .withStartupTimeout(120_000)
    .start();
  const results = await Promise.allSettled([
    mysqlContainerPromise.then((container) => {
      mysqlContainer = container;
    }),
    mariadbContainerPromise.then((container) => {
      mariadbContainer = container;
    }),
  ]);
  for (const result of results) if (result.status === "rejected") throw result.reason;
};

export const releaseMysqlTestContainers = async (): Promise<void> => {
  if (sharedDatabases) return;
  mysqlSuiteLeases -= 1;
  if (mysqlSuiteLeases === 0) {
    await Promise.all([mysqlContainer?.stop(), mariadbContainer?.stop()]);
    mysqlContainer = undefined;
    mysqlContainerPromise = undefined;
    mariadbContainer = undefined;
    mariadbContainerPromise = undefined;
  }
};

// CockroachDB's own advice for test clusters: don't let the schema-change jobs and ranges of dropped
// databases pile up over the run, or gather statistics on tables that live for one test.
// https://www.cockroachlabs.com/docs/stable/local-testing
const COCKROACH_TEST_SETTINGS = [
  "SET CLUSTER SETTING sql.stats.automatic_collection.enabled = false",
  "SET CLUSTER SETTING jobs.registry.interval.adopt = '1s'",
  "SET CLUSTER SETTING jobs.retention_time = '15s'",
  "SET CLUSTER SETTING kv.range_merge.queue_interval = '50ms'",
  "SET CLUSTER SETTING kv.range_split.by_load_merge_delay = '5s'",
];

const applyCockroachTestSettings = async (uri: string): Promise<void> => {
  const client = new Client({ connectionString: uri });
  await client.connect();
  try {
    for (const setting of COCKROACH_TEST_SETTINGS) await client.query(setting);
  } finally {
    await client.end();
  }
};

export const acquireCockroachTestContainer = async (): Promise<void> => {
  if (sharedDatabases) return;
  cockroachSuiteLeases += 1;
  cockroachContainerPromise ??= new CockroachDbContainer("cockroachdb/cockroach:v26.2.2")
    .withCommand([
      "start-single-node",
      "--insecure",
      "--http-addr=0.0.0.0:26258",
      "--locality=region=aws-ap-southeast-1,zone=a",
      "--store=type=mem,size=2GiB",
    ])
    .withDatabase("defaultdb")
    .withUsername("root")
    .withStartupTimeout(120_000)
    .start()
    .then(async (container) => {
      await applyCockroachTestSettings(container.getConnectionUri());
      return container;
    });
  cockroachContainer = await cockroachContainerPromise;
};

export const releaseCockroachTestContainer = async (): Promise<void> => {
  if (sharedDatabases) return;
  cockroachSuiteLeases -= 1;
  if (cockroachSuiteLeases === 0 && cockroachContainer) {
    await cockroachContainer.stop();
    cockroachContainer = undefined;
    cockroachContainerPromise = undefined;
  }
};

// `ZODBASE_TEST_ENGINES` (a comma-separated list of factory names) limits a run to those engines,
// starting only the containers they need: `bun-sqlite,turso-local` needs none.
const testEngines = process.env.ZODBASE_TEST_ENGINES?.split(",").map((name) => name.trim());
const testsEngine = (...names: string[]) => !testEngines || names.some((name) => testEngines.includes(name));

export const acquireTestDatabaseContainers = async (): Promise<void> => {
  const results = await Promise.allSettled([
    testsEngine("postgres") && acquirePostgresTestContainer(),
    testsEngine("mysql", "mariadb") && acquireMysqlTestContainers(),
    testsEngine("cockroach") && acquireCockroachTestContainer(),
  ]);
  for (const result of results) if (result.status === "rejected") throw result.reason;
};

export const releaseTestDatabaseContainers = async (): Promise<void> => {
  await Promise.all([
    testsEngine("postgres") && releasePostgresTestContainer(),
    testsEngine("mysql", "mariadb") && releaseMysqlTestContainers(),
    testsEngine("cockroach") && releaseCockroachTestContainer(),
  ]);
};

const ALL_TEST_DATABASE_FACTORIES: TestDatabaseFactory[] = [
  { name: "bun-sqlite", connection: "ready", create: createBunSqliteDatabase },
  { name: "turso-local", connection: "ready", create: createTursoDatabase },
  { name: "postgres", connection: "ready", create: createPostgresDatabase },
  { name: "cockroach", connection: "ready", create: createCockroachDatabase },
  { name: "mysql", connection: "ready", create: () => createMysqlDatabase("mysql") },
  { name: "mariadb", connection: "ready", create: () => createMysqlDatabase("mariadb") },
  // Each again with its driver opened lazily, as production connects: anything that ran a
  // statement before the driver opened would fail here and nowhere else.
  { name: "bun-sqlite", connection: "lazy", create: () => createBunSqliteDatabase(true) },
  { name: "turso-local", connection: "lazy", create: () => createTursoDatabase(true) },
  { name: "postgres", connection: "lazy", create: () => createPostgresDatabase(true) },
  { name: "cockroach", connection: "lazy", create: () => createCockroachDatabase(true) },
  { name: "mysql", connection: "lazy", create: () => createMysqlDatabase("mysql", true) },
  { name: "mariadb", connection: "lazy", create: () => createMysqlDatabase("mariadb", true) },
];

export const TEST_DATABASE_FACTORIES = ALL_TEST_DATABASE_FACTORIES.filter(({ name }) => testsEngine(name));

export const getSharedTestDatabases = (): string => {
  const started = {
    postgres: postgresContainer?.getConnectionUri(),
    cockroach: cockroachContainer?.getConnectionUri(),
    mysql: mysqlContainer && mysqlOptions(mysqlContainer),
    mariadb: mariadbContainer && mysqlOptions(mariadbContainer),
  } satisfies Partial<SharedTestDatabases>;
  for (const [engine, details] of Object.entries(started))
    if (testsEngine(engine) && !details)
      throw new Error("Test containers must be started before sharing connection details");
  return JSON.stringify(started);
};
