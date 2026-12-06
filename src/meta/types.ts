import type { DbConnection } from '../db'
import type { TResult, TDbError } from '../db/types'

/** Общие опции вызова каталога (сигнал отмены). */
export interface MetaOpts {
	signal?: AbortSignal
}

export interface TableRef {
	schema: string | null
	name: string
	comment: string | null
}

export type TypeCategory =
	| 'integer'
	| 'decimal'
	| 'float'
	| 'string'
	| 'binary'
	| 'boolean'
	| 'date'
	| 'time'
	| 'timestamp'
	| 'other'

export interface ColumnInfo {
	position: number
	name: string
	dataType: string
	typeCategory: TypeCategory
	length: number | null
	/** Для строковых колонок Oracle: 'B' — длина в байтах (BYTE-семантика), 'C' — в символах. Отсутствует у остальных СУБД. */
	charUsed?: 'B' | 'C'
	precision: number | null
	scale: number | null
	nullable: boolean
	defaultValue: string | null
	isPrimaryKey: boolean
	comment: string | null
}

export interface TableDescription {
	schema: string | null
	name: string
	objectType: 'table' | 'view'
	comment: string | null
	columns: ColumnInfo[]
	/**
	 * Имена колонок ОБЫЧНОГО первичного ключа. Временный PK PostgreSQL 18
	 * (PRIMARY KEY … WITHOUT OVERLAPS) сюда не попадает — он исключается как не
	 * представимый в ColumnInfo (см. describeTable).
	 */
	primaryKey: string[]
}

export type ReferentialAction = 'NO ACTION' | 'CASCADE' | 'SET NULL' | 'SET DEFAULT' | 'RESTRICT'

/**
 * Временные внешние ключи PostgreSQL 18 (FOREIGN KEY … PERIOD, pg_constraint.conperiod)
 * из результата ИСКЛЮЧЕНЫ: ForeignKey не несёт признак PERIOD (паритет vv-db-mcp/types.ts),
 * и выдавать их за обычные ключи нельзя. Отдельного поля поэтому нет — см. listForeignKeys.
 */
export interface ForeignKey {
	name: string
	schema: string | null
	table: string
	columns: string[]
	referencedSchema: string | null
	referencedTable: string
	referencedColumns: string[]
	onDelete: ReferentialAction
	onUpdate: ReferentialAction
	/**
	 * Имена дочерних колонок в списке правила ON DELETE SET NULL (col) / SET DEFAULT (col).
	 * Список колонок в referential action поддерживает только PostgreSQL
	 * (pg_constraint.confdelsetcols); у остальных СУБД поле отсутствует (undefined).
	 * `null` — правило без списка колонок (обычный SET NULL/SET DEFAULT, CASCADE и т.п.).
	 */
	onDeleteColumns?: string[] | null
}

export interface IndexColumn {
	name: string | null
	descending: boolean
	/**
	 * Порядковый номер (1-based) колонки в ORDER(...) упорядоченного columnstore-индекса
	 * (SQL Server). Присутствует только у колонок, входящих в ORDER(...); у остальных
	 * колонок columnstore и у колонок прочих типов индексов — undefined.
	 */
	orderOrdinal?: number
}

export interface IndexInfo {
	name: string
	/**
	 * Схема, в которой живёт индекс. В Oracle индекс может находиться в схеме, отличной от
	 * схемы таблицы, и одноимённые индексы разных владельцев по голому имени неразличимы.
	 * `null` — у СУБД без схем (Firebird); поле опционально, чтобы адаптеры без схемы
	 * (или ещё не обновлённые) могли его не заполнять.
	 */
	schema?: string | null
	unique: boolean
	primary: boolean
	columns: IndexColumn[]
	/**
	 * Признак фильтрованного индекса (sys.indexes.has_filter, SQL Server): индексирует
	 * только строки, удовлетворяющие WHERE-предикату. Присутствует только у mssql.
	 */
	filtered?: boolean
	/**
	 * WHERE-предикат фильтрованного индекса (sys.indexes.filter_definition, SQL Server).
	 * Может быть null даже при filtered=true — определение недоступно без прав
	 * VIEW DEFINITION на таблицу. Присутствует только у mssql.
	 */
	filterDefinition?: string | null
}

/**
 * Временные ограничения PostgreSQL 18 (PRIMARY KEY/UNIQUE … WITHOUT OVERLAPS,
 * pg_constraint.conperiod) из результата ИСКЛЮЧЕНЫ: ConstraintInfo не несёт признак PERIOD
 * (паритет vv-db-mcp/types.ts), и выдавать их за обычные нельзя. Отдельного поля поэтому
 * нет — см. listConstraints.
 */
export interface ConstraintInfo {
	name: string
	type: 'primary_key' | 'unique' | 'check'
	columns: string[]
	expression: string | null
	/**
	 * Схема таблицы, которой принадлежит ограничение. В Oracle — владелец таблицы: запрос
	 * с `schema: null` сводится resolve-методом к единственному владельцу (при совпадении
	 * имени таблицы у нескольких владельцев возвращается AMBIGUOUS_OBJECT, а не смешанный
	 * список). `null` — у СУБД без схем (Firebird); поле опционально, чтобы адаптеры без
	 * схемы могли его не заполнять.
	 */
	schema?: string | null
}

export interface RoutineRef {
	schema: string | null
	name: string
	kind: 'procedure' | 'function'
	/**
	 * Типы входных аргументов в порядке объявления (сигнатура). Различает перегрузки
	 * одного имени там, где они возможны (PostgreSQL: `public.f(integer)` и
	 * `public.f(text)` — разные объекты каталога). `null` — когда СУБД не различает
	 * перегрузки по сигнатуре (Oracle standalone / mssql / firebird), тогда
	 * (schema, name, kind) уже однозначно идентифицирует рутину.
	 */
	argTypes: string[] | null
}

export interface TriggerInfo {
	schema: string | null
	name: string
	table: string
	/** Схема таблицы, на которой висит триггер; в Oracle может отличаться от schema (владельца триггера). */
	tableSchema: string | null
	/**
	 * Колонка, на элементах которой срабатывает триггер. Не null только для Oracle
	 * `INSTEAD OF`-триггеров вложенных коллекций представлений (`ON NESTED TABLE … OF …`):
	 * их цель — DML над элементами коллекции, а не над строками таблицы/представления.
	 * Для обычных триггеров (и во всех прочих СУБД) — null.
	 */
	column: string | null
	timing: 'before' | 'after' | 'instead_of' | 'compound'
	events: Array<'insert' | 'update' | 'delete' | 'truncate'>
	enabled: boolean
}

export interface SequenceRef {
	schema: string | null
	name: string
}

/**
 * Текст определения объекта БД (view/процедура/функция/триггер). Возвращается массивом,
 * потому что имя не всегда уникально: перегрузки функций PostgreSQL и одноимённые
 * триггеры разных таблиц — легитимный случай, адаптер возвращает все совпадения.
 */
export interface DefinitionInfo {
	schema: string | null
	name: string
	table: string | null
	objectType: 'view' | 'procedure' | 'function' | 'trigger'
	/** Текст определения; null, если недоступен (шифрование, нет прав). */
	definition: string | null
	/** 'full' — полный CREATE, 'body' — только тело. */
	definitionKind: 'full' | 'body'
}

/**
 * Контракт адаптера каталога.
 *
 * Семантика `schema: null` у Oracle различается по методам:
 *
 * - describeTable/listIndexes/listConstraints (а также listForeignKeys/listTriggers,
 *   когда задан `table`) разрешают имя в ОДИН объект каталога. mssql/pg под `null`
 *   подставляют дефолтную схему ('dbo'/'public'); Oracle под `null` ищет таблицу среди
 *   всех владельцев (дефолтной схемы нет) и при совпадении имени у нескольких
 *   владельцев возвращает ошибку AMBIGUOUS_OBJECT с предложением указать схему, а при
 *   единственном совпадении — найденного владельца; Firebird под `null` читает все
 *   объекты (схем нет) и возвращает `null` в поле schema.
 *
 * - Списочные методы (listTables/listViews/listRoutines/listSequences, а также
 *   listForeignKeys/listTriggers без фильтра `table`) читают НЕСКОЛЬКО объектов и под
 *   `schema: null` возвращают список, который может содержать записи разных владельцев:
 *   у Oracle каждая запись несёт своего владельца в поле schema.
 *
 * Каждый метод возвращает TResult — ошибка выполнения не бросается, а приходит как
 * `{ ok: false, error: TDbError }`, консистентно с exec/version/ping. TResult покрывает
 * только ошибки выполнения. Адаптер получает уже проверенный обязательный аргумент
 * `table` (string): невалидное или отсутствующее значение отклоняет публичный фасад
 * (DbMeta) с TypeError до обращения к адаптеру, поэтому сам адаптер за валидность
 * обязательных аргументов не отвечает.
 */
export interface CatalogAdapter {
	listSchemas(db: DbConnection, o: MetaOpts): Promise<TResult<string[], TDbError>>
	listTables(db: DbConnection, o: MetaOpts & { schema?: string }): Promise<TResult<TableRef[], TDbError>>
	listViews(db: DbConnection, o: MetaOpts & { schema?: string }): Promise<TResult<TableRef[], TDbError>>
	describeTable(
		db: DbConnection,
		o: MetaOpts & { schema: string | null; table: string },
	): Promise<TResult<TableDescription, TDbError>>
	listForeignKeys(db: DbConnection, o: MetaOpts & { schema?: string; table?: string }): Promise<TResult<ForeignKey[], TDbError>>
	listIndexes(db: DbConnection, o: MetaOpts & { schema: string | null; table: string }): Promise<TResult<IndexInfo[], TDbError>>
	listConstraints(
		db: DbConnection,
		o: MetaOpts & { schema: string | null; table: string; type?: 'primary_key' | 'unique' | 'check' },
	): Promise<TResult<ConstraintInfo[], TDbError>>
	listRoutines(db: DbConnection, o: MetaOpts & { schema?: string; kind?: 'procedure' | 'function' }): Promise<TResult<RoutineRef[], TDbError>>
	listTriggers(db: DbConnection, o: MetaOpts & { schema?: string; table?: string }): Promise<TResult<TriggerInfo[], TDbError>>
	listSequences(db: DbConnection, o: MetaOpts & { schema?: string }): Promise<TResult<SequenceRef[], TDbError>>
	getDdl(
		db: DbConnection,
		o: MetaOpts & { schema?: string; name: string; objectType: 'view' | 'procedure' | 'function' | 'trigger'; table?: string },
	): Promise<TResult<DefinitionInfo[], TDbError>>
}
