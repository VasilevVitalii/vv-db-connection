# Триаж scan-0006 (132 находки) → партии фикса

Каждая партия кода = build (0 error TS) + `npm test` + `npm version patch` + коммит.
Тестовые/док-партии — build+test без бампа версии (или бамп, если трогаем src).

## Батч 1 — фасад и типы (#1–#8)
- src/db/index.ts: #1 async-обработчик/thenable (повтор), #2 отмена до запуска vs probe,
  #3 COMMIT_TIMEOUT/ABORTED не метят подозрительным, #4 committing→idleError затирает commitTimeout,
  #5 execTxDynamic вне _active
- src/db/connection.ts: #6 dbTitle kind не проверен
- src/db/types.ts: #7 TDbParam discriminated union, #8 IDbAdapterInternal структурная совместимость

## Батч 2 — хелперы и лексер (#9–#14)
- helpers.ts: #9 isDbError/toDbError (повтор), #10 abortedError reason.message тип
- placeholders.ts: #11 E-string/dollar-теги (повтор), #12 коммент о повторном входе,
  #13 restore квадратично, #14 skipMaskedComment пробелы

## Батч 3 — Firebird (#15–#20)
- #15 q'…' литералы, #16 INSERT…RETURNING (повтор), #17 releaseAsync повтор,
  #18 сигнал после committing, #19 attach-отмена до finally, #20 COMMIT-ошибка→ROLLBACK

## Батч 4 — MSSQL (#21–#27)
- #21 mssqlType прототип, #22 дубли имён (повтор), #23 сигнал до подключения,
  #24 синхронный throw query(), #25 сигнал после begin(), #26 COMMIT после watchdog (повтор),
  #27 pool.close повторно

## Батч 5 — Oracle (#28–#33)
- #28 Map типов, #29 REFERENCING quoted id (повтор), #30 __proto__ bind,
  #31 break() простаивающая сессия (повтор), #32 boundedWait→drop, #33 незавершённые exec→COMMIT

## Батч 6 — PostgreSQL (#34–#39)
- #34 OID 1040 macaddr8[], #35 сигнал до connect, #36 буферизация простого протокола,
  #37 незавершённые exec, #38 ROLLBACK swallowed (повтор), #39 COMMIT транспортный сбой

## Батч 7 — src/meta (#40–#65)
- ora: #40–#44 (UPPER-фильтры, FK/триггеры, функц. индекс, generated, COMPOUND)
- pg: #45–#49 (format_type регистр, GENERATED ALWAYS AS, col_description, недостижимый код, TRUNCATE bit)
- fb: #50–#52 (trim, FSN null, коммент)
- mssql: #53–#57 (db_ префикс, alias-типы, key_ordinal, head, columnstore)
- index: #58–#60 (getCatalog мутабельный, сортировка, describeTable)
- common: #61–#64 (пробел, rowversion binary, схлоп пробелов, INTERVAL)
- types: #65 (truncate событие)

## Батч 8 — test (#66–#125, 60 находок)
dbconnection #66–#74, ora #75–#89, tx-timeout #90–#95, fb #96–#101, pg #102–#103,
mssql #104–#106, review-fixes #107–#109, placeholders #110, helpers #111–#115,
withtxtimeout #116–#117, error #118, meta #119–#120, execstream-callback-throw #121–#122,
execstream-abort #123, ora-pool-race #124–#125

## Батч 9 — README + package.json (#126–#132)
- #126 smoke-тест npm pack, #127 версии драйверов в примерах, #128–#131 README-неточности,
  #132 таймаут kind: query (повтор)

## После закрытия
- Повторный map-reduce скан (scan-parallel.sh) для подтверждения нуля.
