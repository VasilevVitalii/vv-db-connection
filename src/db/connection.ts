// Connection settings for the supported databases. The package owns these types —
// it does not depend on vv-config-conn, so a consumer passes the connection as a
// plain object and its schema lives here.

export type TMssqlAuth =
	| { kind: 'mssql'; user: string; password: string }
	| { kind: 'ntlm'; domain: string; user: string; password: string }

export type TConnMssql = {
	kind: 'mssql'
	// Host, or a named instance as `host\instance`. When `server` names an instance, `port`
	// must be omitted (the instance's port is resolved via SQL Browser); a named instance
	// combined with an explicit `port` is rejected at construction.
	server: string
	port?: number
	database?: string
	auth: TMssqlAuth
	trustServerCertificate?: boolean
	encrypt?: boolean
	ca?: string // PEM CA certificate(s); passed to tedious as cryptoCredentialsDetails.ca
	// ms; drives tedious connectionTimeout + tarn acquire/create. 0 is not a portable
	// "no timeout" sentinel: as in pg/ora the option is simply omitted and the driver
	// defaults apply (see the README note on connectTimeout).
	connectTimeout?: number
}

export type TConnPg = {
	kind: 'pg'
	host: string
	port?: number
	database: string
	user: string
	password: string
	ssl?: boolean | { ca?: string; trustServerCertificate?: boolean }
	connectTimeout?: number // ms; pg connectionTimeoutMillis (0 = omit, driver default)
}

export type TOraPrivilege = 'SYSDBA' | 'SYSOPER' | 'SYSASM' | 'SYSBACKUP' | 'SYSDG' | 'SYSKM' | 'SYSRAC'

export type TConnOra = {
	kind: 'ora'
	host: string
	port?: number
	service: string
	user: string
	password: string
	privilege?: TOraPrivilege
	connectTimeout?: number // ms; converted to seconds for oracledb connectTimeout (0 = omit, driver default)
	// oracledb pool sizing; pooled connections default to a minimum of 0 and a maximum of 4.
	poolMin?: number
	poolMax?: number
	poolIncrement?: number
	// ms; how long a getConnection() call waits for a free slot before failing
	// (oracledb queueTimeout, 0 = never).
	queueTimeout?: number
}

export type TConnFb = {
	kind: 'fb'
	host: string
	port?: number
	database: string
	user: string
	password: string
	charset?: 'UTF8' | 'WIN1251'
	// How BIGINT/INT128 and fixed-point NUMERIC/DECIMAL results are exposed:
	// 'lossy' (default) decodes through JS Number and may lose precision for any
	// value not exactly representable as a Number — integers beyond 2^53 and
	// fractional values such as 0.1; 'safe' returns a number when exact and a
	// string otherwise; 'string'
	// always returns an exact scaled string; this mode governs results only, never
	// inputs. Passing a JS bigint as an input parameter is not supported: node-firebird
	// binds it as INT128, a type that exists only since Firebird 4.0, and this package
	// targets Firebird 3.x, so there is no INT128 to bind to and the call fails.
	numericMode?: 'lossy' | 'safe' | 'string'
	// ms; rips the socket of a TCP connect / handshake / attach that is still stuck.
	// node-firebird has no attach timeout of its own, so a firewalled host (SYN dropped
	// rather than refused) would otherwise hang the attach for the OS's TCP timeout.
	// 0 disarms this adapter-side timer entirely (unlike mssql/pg/ora, where 0 means
	// "use the driver default").
	connectTimeout?: number
}

// The discriminated union over all supported connections; its "kind" is the single
// source for the list of databases this package talks to.
export type TConnectionParam = TConnMssql | TConnOra | TConnPg | TConnFb
export type TDbKind = TConnectionParam['kind']

// Static connection metadata, computed straight from the connection settings. DbConnection
// serves these synchronously without loading a driver module, so they must not depend on
// the adapter.
// Formats a host:port endpoint for display. An IPv6 literal needs brackets around it
// so the address/port boundary stays unambiguous (`[::1]:5432`, not `::1:5432`). A host
// that already carries brackets is left as-is, and an IPv4 address or a hostname is used
// unchanged.
function formatAddress(host: string, port: number): string {
	const endpoint = host.startsWith('[') && host.endsWith(']') ? host
		: host.includes(':') ? `[${host}]` : host
	return `${endpoint}:${port}`
}

export function dbTitle(c: TConnectionParam): string {
	switch (c.kind) {
		// A named instance (host\instance) resolves its port through SQL Browser, so appending
		// :1433 would misreport the endpoint (the instance may listen elsewhere). Print the
		// server verbatim for a named instance; a plain host keeps the host:port format.
		case 'mssql': {
			const named = c.server.includes('\\')
			return named
				? `${c.server} [${c.database ?? 'default'}]`
				: `${formatAddress(c.server, c.port ?? 1433)} [${c.database ?? 'default'}]`
		}
		case 'pg':    return `${formatAddress(c.host, c.port ?? 5432)} [${c.database}]`
		case 'ora':   return `${formatAddress(c.host, c.port ?? 1521)} [${c.service}]`
		case 'fb':    return `${formatAddress(c.host, c.port ?? 3050)} [${c.database}]`
		// An unknown kind must still yield a string, not undefined: DbConnection accepts such
		// an object at runtime (the fallback is pinned by test/connection-fallback.test.ts).
		// Only the kind is known here - an endpoint cannot be derived for an unsupported
		// driver, so the fallback reports the kind when it is a string, and 'unknown' when
		// `kind` is missing or not a string (the return type must never leak undefined or a
		// non-string through the cast).
		default: {
			// Exhaustiveness guard: for the supported union `c` narrows to `never` here, so the
			// assignment compiles; adding a kind to TConnectionParam without a case above makes
			// this a compile error instead of silently hitting the runtime fallback.
			const _never: never = c
			const kind = (_never as { kind?: unknown }).kind
			return typeof kind === 'string' ? kind : 'unknown'
		}
	}
}

export function dbUser(c: TConnectionParam): string {
	switch (c.kind) {
		case 'mssql': return c.auth.kind === 'ntlm' ? `${c.auth.domain}\\${c.auth.user}` : c.auth.user
		case 'pg':    return c.user
		case 'ora':   return c.user
		case 'fb':    return c.user
		// Exhaustiveness guard (see dbTitle): `c` narrows to `never` for the supported union,
		// so adding a kind without a case above becomes a compile error.
		default: {
			const _never: never = c
			void _never
			return ''
		}
	}
}
