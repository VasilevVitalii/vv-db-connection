# Triage — scan-20261203-0007 (162 находки)

Повторный map-reduce после батчей 1–5 (v2.0.19). `--findings` = scan-0006.

## Итог
- 162 находки: `src/db` 36 (#1–#36), `src/meta` 37 (#37–#73), `test` 79 (#74–#152), `config/README` 10 (#153–#162).
- ~128 помечены «не исправлено с прошлого ревью» (0006) — ожидаемо для src/meta/test/README (не трогались),
  НО также ~12 из них — мои адаптерные фиксы батчей 1–5, которые скан считает неполными.
- ~34 новые (без маркировки) — уточнения/новые аспекты.

## Неполные фиксы батчей 1–5 (закрыть первыми)
- #2  index.ts `_markUsed` — не помечает подозрительным `COMMIT_ABORTED` (только `COMMIT_TIMEOUT`).
- #3  index.ts — повторный `committing` снова вызывает `arm()`, сбрасывая дедлайн COMMIT.
- #7  types.ts — `IDbAdapterInternal` по-прежнему присваивается `IDbAdapter` (бивариантность); `committing` протекает.
- #9  placeholders — `isIdentifierChar` суррогатные пары (вне BMP) расходятся между проходами.
- #10 placeholders — `maskBlockComments` не знает Firebird `q'…'` (в отличие от `SQL_ATOM_FB`).
- #12 placeholders — `skipMaskedComment` принимает любой разделитель, а не выбранный маскировщиком.
- #14 fb.ts — `ret.data.length > 0` ≠ «открыт курсор»; бескурсорный пустой результат → `fetchAsync` без курсора.
- #18 mssql.ts — abort при `begin()`: поздно полученное соединение не освобождается/не закрывается.
- #20 mssql.ts — синхронный throw из `query()` не снимает teardown-слушатель, ждёт `done`/watchdog.
- #24 ora.ts — `oracleReferencingNames`: неякорный REFERENCING, quoted `"new value"` не матчится с `:"new value"`.
- #27 ora.ts — `drain()` игнорирует результат `boundedWait`; таймаут `break()` ждёт `close({drop:true})` без ограничения.
- #36 pg.ts — подтверждённый сервером отказ COMMIT не отделён от потери ответа (`COMMIT_ABORTED`).

## Новые адаптерные (src/db) находки
#1 (index async handler), #4 (index liveness race), #5 (types Object.freeze), #6 (types void cb),
#8 (helpers abort-подписчики race), #11 (placeholders lineCommentEnd O(n²)), #13 (placeholders незакрытый блок),
#15 (fb abort после transaction), #16 (fb fire-and-forget exec), #17 (mssql abort close до settle),
#19 (mssql teardown listener aborted), #21 (mssql fire-and-forget exec), #22 (mssql COMMIT transport → COMMIT_ABORTED),
#23 (ora OUT/INOUT maxSize), #25 (ora execStream abort до getConnection), #26 (ora execStream буферизация наборов),
#28 (ora teardown listener aborted), #29 (ora fire-and-forget ранний отказ), #30 (ora rollback вне операций),
#31 (pg isSingleStatement вложенные комментарии), #32 (pg параллельные close()), #33 (pg tx connect aborted),
#34 (pg после BEGIN нет проверки signal), #35 (pg abandoned exec ранний отказ).

## Остальное (после src/db)
- src/meta: #37–#73 (ora 37–43, pg 44–51, fb 52–56, mssql 57–63, index 64–67, common 68–71, types 72–73).
- test: #74–#152 (много «отсутствие теста»/риск — моки часов, барьеры, случайные имена).
- config/README: #153–#162 (smoke-тест из npm pack, ES2022, README-неточности).

## Порядок
1. Батч 6 — неполные адаптерные фиксы (#2,3,7,9,10,12,14,18,20,24,27,36) + связанные новые (#29,35,15,16,21,22,30,34).
2. Батч 7+ — остальные новые src/db.
3. Батч meta — src/meta #37–#73.
4. Батч test — #74–#152.
5. Батч config/README — #153–#162.
6. Повторный scan.
