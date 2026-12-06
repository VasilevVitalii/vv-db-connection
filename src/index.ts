export { DbConnection } from './db'
export { dbTitle, dbUser } from './db/connection'

export type { TResult } from './tresult'
export type {
	TConnectionParam,
	TDbKind,
	TConnMssql,
	TConnPg,
	TConnOra,
	TConnFb,
	TMssqlAuth,
	TOraPrivilege,
} from './db/connection'
export type {
	TDbParam,
	TDbCol,
	TDbRes,
	TDbStreamEvent,
	TDbError,
	TDbErrorKind,
	TExecOptions,
	TTxOptions,
	TDbTxResult,
	TDbTxExec,
	TDbTxCb,
	IDbAdapter,
} from './db/types'
export type { DbMeta } from './meta'
export type {
	MetaOpts,
	TableRef,
	TypeCategory,
	ColumnInfo,
	TableDescription,
	ReferentialAction,
	ForeignKey,
	IndexColumn,
	IndexInfo,
	ConstraintInfo,
	RoutineRef,
	TriggerInfo,
	SequenceRef,
	DefinitionInfo,
} from './meta'
