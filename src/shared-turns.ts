import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";

import { identityOf, TENANT_COLUMN } from "./columns";
import type { Connection } from "./connection";
import { OwnText } from "./own-text";
import { Statement } from "./statement";

const RENEWED_EVERY_MS = 5000;

/** Several renewals, so that a slow one costs no turn. */
const STALE_AFTER_S = 20;

const FIRST_PAUSE_MS = 10;
const LONGEST_PAUSE_MS = 200;

/**
 * - `claim`: an instance wants the turn.
 * - `held`: it has the turn, and this is the change it makes.
 * - `alive`: it still runs.
 * - `lost`: another instance took over. Never deleted with the others, since it
 *   is what stops a late statement.
 */
type Kind = "claim" | "held" | "alive" | "lost";

interface Claim {
  id: string;
  isHeld: boolean;
  isStale: boolean;
  isLost: boolean;
  change: string;
}

/** The turn of one change in one workspace. */
export class Turn {
  readonly #table: string;
  #statements = 0;
  readonly id = randomUUID();
  readonly tenant: string;
  /** Whether ClickHouse may have applied a part of the change. */
  isTouched = false;

  constructor(table: string, tenant: string) {
    this.#table = table;
    this.tenant = tenant;
  }

  /**
   * SQL that is true until another instance takes over. ClickHouse evaluates it
   * when it runs the statement or the mutation, so one that a paused or dead
   * instance sent changes nothing after that.
   */
  holds(statement: Statement): string {
    this.#statements += 1;
    statement.queryId = `${this.id}.${this.#statements}`;
    return `(SELECT countIf(kind = 'claim') > 0 AND countIf(kind = 'lost') = 0
      FROM ${this.#table} WHERE ${ownRows(statement, this.tenant, this.id)})`;
  }
}

function ownRows(statement: Statement, tenant: string, id: string): string {
  return `${TENANT_COLUMN} = ${statement.bind("String", tenant)} AND id = ${statement.bind("String", id)}`;
}

/**
 * Lets one instance of the project at a time change a workspace of a stream.
 *
 * ClickHouse has no lock and no atomic update of a row. So each instance stores
 * its claim first, then looks: it has the turn when it sees no other claim. Of
 * two that claim together, the one that looks last always sees the other.
 *
 * A change is written down before it starts. When its instance dies, the claim
 * goes stale, and the next turn finishes the change before its own.
 */
export class SharedTurns<Change> {
  readonly #connection: Connection;
  readonly #name: string;
  readonly #table: string;
  readonly #apply: (change: Change, turn: Turn) => Promise<void>;
  readonly #changes = new OwnText<Change>("v8");

  private constructor(
    connection: Connection,
    name: string,
    apply: (change: Change, turn: Turn) => Promise<void>,
  ) {
    this.#connection = connection;
    this.#name = name;
    this.#table = connection.table(name);
    this.#apply = apply;
  }

  /**
   * Creates the table of the turns. Rejects for a user who cannot read
   * `system.processes`, rather than when an instance dies.
   */
  static async open<Change>(
    connection: Connection,
    stream: string,
    apply: (change: Change, turn: Turn) => Promise<void>,
  ): Promise<SharedTurns<Change>> {
    const turns = new SharedTurns(connection, `${stream}._turns`, apply);
    await connection.run("SELECT 1 FROM system.processes LIMIT 0");
    await connection.run(
      `CREATE TABLE IF NOT EXISTS ${turns.#table} (
        ${TENANT_COLUMN} String,
        id String,
        kind LowCardinality(String),
        at DateTime64(3, 'UTC') DEFAULT now64(3),
        change String
      )
      ENGINE = MergeTree
      ORDER BY (${TENANT_COLUMN}, id)
      TTL toDateTime(at) + toIntervalDay(1) DELETE WHERE kind IN ('alive', 'lost')`,
    );
    return turns;
  }

  /**
   * Runs a change, again when another instance took over meanwhile.
   *
   * @param isWrittenDown False for a change that a dead instance may leave as it is
   */
  async run(
    tenantId: string,
    change: Change,
    isWrittenDown = true,
  ): Promise<void> {
    const note = isWrittenDown ? this.#changes.write(change) : "";
    let isDone = false;
    while (!isDone) {
      isDone = await this.#inTurn(tenantId, async (turn) => {
        await this.#note(turn.tenant, turn.id, "held", note);
        await this.#apply(change, turn);
      });
    }
  }

  /** Finishes the changes of dead instances in every workspace. */
  async finishLeft(): Promise<void> {
    const rows = await this.#connection.rows(
      `SELECT DISTINCT ${TENANT_COLUMN} FROM (
        SELECT ${TENANT_COLUMN}, id FROM ${this.#table} GROUP BY ${TENANT_COLUMN}, id
        HAVING ${IS_CLAIM} AND (countIf(kind = 'lost') > 0 OR ${IS_STALE})
      )`,
    );
    for (const [tenant] of rows) {
      await this.#inTurn(String(tenant), () => Promise.resolve());
    }
  }

  /** Resolves to false when the turn was given up or lost before the end. */
  async #inTurn(
    tenantId: string,
    work: (turn: Turn) => Promise<void>,
  ): Promise<boolean> {
    const turn = new Turn(this.#table, identityOf(tenantId));
    const renewal = setInterval(() => {
      this.#note(turn.tenant, turn.id, "alive").catch(() => undefined);
    }, RENEWED_EVERY_MS).unref();
    try {
      const left = await this.#claim(turn);
      if (!left) {
        await this.#forget(turn, turn.id);
        await sleep(LONGEST_PAUSE_MS);
        return false;
      }
      for (const claim of left) await this.#finish(claim, turn);
      turn.isTouched = false;
      await work(turn);
      if (!(await this.#isHeld(turn))) return false;
      await this.#forget(turn, turn.id);
      return true;
    } catch (failure) {
      const settled = turn.isTouched
        ? this.#note(turn.tenant, turn.id, "lost")
        : this.#forget(turn, turn.id);
      await settled.catch(() => undefined);
      throw failure;
    } finally {
      clearInterval(renewal);
    }
  }

  /**
   * Waits for the turn. Resolves to the claims of dead instances, or to nothing
   * when this one has to claim again. It looks again after it takes over, for a
   * change written down in between.
   */
  async #claim(turn: Turn): Promise<Claim[] | undefined> {
    await this.#note(turn.tenant, turn.id, "claim");
    for (
      let pause = FIRST_PAUSE_MS;
      ;
      pause = Math.min(pause * 2, LONGEST_PAUSE_MS)
    ) {
      const claims = await this.#claims(turn.tenant);
      const own = claims.findIndex(({ id }) => id === turn.id);
      if (own === -1 || claims[own].isLost) return undefined;
      const others = claims.filter(({ id }) => id !== turn.id);
      const live = others.filter(({ isLost }) => !isLost);
      if (live.length === 0) return others;
      const stale = live.filter(({ isStale }) => isStale);
      for (const { id } of stale) await this.#note(turn.tenant, id, "lost");
      if (stale.length > 0) continue;
      const isBehind = claims
        .slice(0, own)
        .some(({ isHeld, isLost }) => !isHeld && !isLost);
      if (isBehind) return undefined;
      await sleep(pause);
    }
  }

  async #finish({ id, change }: Claim, turn: Turn): Promise<void> {
    await this.#statementsEnd(id);
    if (change !== "") await this.#apply(this.#changes.read(change), turn);
    await this.#forget(turn, id);
  }

  /** ClickHouse goes on with an insert after the instance that sent it died. */
  async #statementsEnd(id: string): Promise<void> {
    const statement = new Statement();
    const query = `SELECT count() FROM system.processes WHERE startsWith(query_id, ${statement.bind("String", id)})`;
    for (;;) {
      const [[running]] = await this.#connection.rows(query, statement);
      if (Number(running) === 0) return;
      await sleep(LONGEST_PAUSE_MS);
    }
  }

  /** The claims of a workspace, the oldest first. */
  async #claims(tenant: string): Promise<Claim[]> {
    const statement = new Statement();
    const rows = await this.#connection.rows(
      `SELECT id, countIf(kind = 'held') > 0, ${IS_STALE}, countIf(kind = 'lost') > 0, maxIf(change, kind = 'held')
      FROM ${this.#table} WHERE ${TENANT_COLUMN} = ${statement.bind("String", tenant)}
      GROUP BY id HAVING ${IS_CLAIM}
      ORDER BY min(at), id`,
      statement,
    );
    return rows.map(([id, isHeld, isStale, isLost, change]) => ({
      id: String(id),
      isHeld: Boolean(isHeld),
      isStale: Boolean(isStale),
      isLost: Boolean(isLost),
      change: String(change),
    }));
  }

  async #isHeld(turn: Turn): Promise<boolean> {
    const statement = new Statement();
    const [[isHeld]] = await this.#connection.rows(
      `SELECT ${turn.holds(statement)}`,
      statement,
    );
    return Boolean(isHeld);
  }

  async #note(
    tenant: string,
    id: string,
    kind: Kind,
    change = "",
  ): Promise<void> {
    const row = { [TENANT_COLUMN]: tenant, id, kind, change };
    await this.#connection.insert(this.#name, [row], "alone");
  }

  /**
   * Deletes a claim, and the change written down with it, which may name a
   * person. That of another instance goes only while this turn holds, so only
   * once its change is finished.
   */
  async #forget(turn: Turn, id: string): Promise<void> {
    const statement = new Statement();
    const condition = [
      ownRows(statement, turn.tenant, id),
      "kind != 'lost'",
      ...(id === turn.id ? [] : [turn.holds(statement)]),
    ].join(" AND ");
    await this.#connection.mutate(
      this.#name,
      `DELETE WHERE ${condition}`,
      statement,
    );
  }
}

/**
 * A paused instance can write its change down after another one took over and
 * deleted its claim. That change counts as a claim, or it would never go.
 */
const IS_CLAIM = "countIf(kind IN ('claim', 'held')) > 0";

const IS_STALE = `max(at) < now64(3) - toIntervalSecond(${STALE_AFTER_S})`;
