#!/usr/bin/env python3
"""scan_parallel.py — map-reduce ревью TypeScript/Node-проекта через RouterAI.

Зачем: однопроходный scan.py упирается в конечное внимание ОДНОГО запроса — модель
останавливается после ~15-20 самых заметных замечаний и не доходит до глубоких/нишевых
слоёв. Здесь пакет делится на участки, каждый ревьюится отдельным параллельным запросом
(у каждого полный бюджет вывода), затем замечания сливаются в один отчёт с
перенумерацией. Слои вскрываются за один раунд, а не через серию scan/fix.

Настройки из .ai/.env: SCAN_API_URL, SCAN_MODEL, SCAN_EFFORT, SCAN_MAX_TOKENS, SCAN_WORKERS.
Ключ API — из ~/.hermes/.env (HERMES_CUSTOM_ROUTERAI_RU_API_KEY).
"""
import argparse
import concurrent.futures
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import price
import scan as _scan  # SYSTEM, AI_DIR, ENV_FILE, load_env, load_key, read_if

AI_DIR = _scan.AI_DIR
ENV_FILE = _scan.ENV_FILE
SYSTEM = _scan.SYSTEM

# Участки: имя -> список путей (файл — как есть; каталог — все *.ts внутри рекурсивно).
# Каждый участок получает собственный запрос с полным бюджетом вывода.
CHUNKS = [
    ("фасад (src/db/index.ts)", ["src/db/index.ts"]),
    ("вход и типы (src/index, tresult, connection, db/types)",
     ["src/index.ts", "src/tresult.ts", "src/db/connection.ts", "src/db/types.ts"]),
    ("хелперы и лексер (helpers, placeholders)",
     ["src/db/helpers.ts", "src/db/placeholders.ts"]),
    ("адаптер Firebird", ["src/db/adapters/fb.ts"]),
    ("адаптер MSSQL", ["src/db/adapters/mssql.ts"]),
    ("адаптер Oracle", ["src/db/adapters/ora.ts"]),
    ("адаптер PostgreSQL", ["src/db/adapters/pg.ts"]),
    ("мета Oracle+PG", ["src/meta/ora.ts", "src/meta/pg.ts"]),
    ("мета Firebird+MSSQL", ["src/meta/fb.ts", "src/meta/mssql.ts"]),
    ("мета ядро (index, common, types)",
     ["src/meta/index.ts", "src/meta/common.ts", "src/meta/types.ts"]),
    ("тест dbconnection", ["test/dbconnection.test.ts"]),
    ("тест ora", ["test/ora.test.ts"]),
    ("тест tx-timeout + fb", ["test/tx-timeout.test.ts", "test/fb.test.ts"]),
    ("тест pg + mssql", ["test/pg.test.ts", "test/mssql.test.ts"]),
    ("тест review-fixes + placeholders + helpers",
     ["test/review-fixes.test.ts", "test/placeholders.test.ts", "test/helpers.ts"]),
    ("тест withtxtimeout + error + meta + мелкие",
     ["test/withtxtimeout.test.ts", "test/error.test.ts", "test/meta.test.ts",
      "test/execstream-callback-throw.test.ts", "test/execstream-abort.test.ts",
      "test/ora-implicit-results-errors.test.ts", "test/mssql-config.test.ts",
      "test/ora-pool-race.test.ts", "test/meta-kind.test.ts", "test/pg-ssl.test.ts",
      "test/connection.test.ts", "test/multi.test.ts", "test/connection-fallback.test.ts"]),
    ("конфиг и README", ["package.json", "tsconfig.json", "README.md"]),
]

FINDING_HEAD = re.compile(r"(?m)^## \d+\. ")


def expand_files(project, paths):
    files = []
    for p in paths:
        full = os.path.join(project, p)
        if os.path.isdir(full):
            for dp, _, fns in sorted(os.walk(full)):
                for fn in sorted(fns):
                    if fn.endswith(".ts"):
                        files.append(os.path.relpath(os.path.join(dp, fn), project))
        elif os.path.isfile(full):
            files.append(p)
        else:
            print(f"WARN: нет пути {p}", file=sys.stderr)
    return files


def dump_files(project, files):
    parts = []
    for rel in files:
        parts.append(f"\n===== FILE: {rel} =====\n")
        with open(os.path.join(project, rel)) as f:
            for i, line in enumerate(f, 1):
                parts.append(f"{i:4}| {line}".rstrip("\n") + "\n")
    return "".join(parts)


def build_user(chunk_name, chunk_text, agreed, debt, findings):
    user = (
        "## ОБЛАСТЬ РЕВЬЮ\n"
        f"Ты ревьюешь ТОЛЬКО этот участок пакета «{chunk_name}». Файлы других участков "
        "ревьюют отдельные запросы — их здесь нет, не ищи их и не ссылайся на них.\n\n"
        "## КОД УЧАСТКА\n" + chunk_text
    )
    if agreed:
        user += "\n\n## ПРИНЯТЫЕ РЕШЕНИЯ ВЛАДЕЛЬЦА (сознательные, НЕ переоткрывать)\n" + agreed
    if debt:
        user += "\n\n## ПРИНЯТЫЙ ДОЛГ (известные ограничения, не новые находки)\n" + debt
    if findings:
        user += (
            "\n\n## ПРОШЛОЕ РЕВЬЮ (проверить)\n"
            "Проверяй только пункты, касающиеся твоих файлов этого участка; "
            "пункты по другим участкам игнорируй.\n" + findings
        )
    return user


def review_chunk(args, key, chunk_name, chunk_text, agreed, debt, findings):
    user = build_user(chunk_name, chunk_text, agreed, debt, findings)
    body = {
        "model": args.model,
        "max_tokens": args.max_tokens,
        "temperature": 0.2,
        "reasoning_effort": args.effort,
        "messages": [
            {"role": "system", "content": SYSTEM},
            {"role": "user", "content": user},
        ],
    }
    payload = json.dumps(body).encode()
    # RouterAI периодически рвёт соединение (SSL EOF / Connection reset) на крупных
    # участках — повтор с backoff, чтобы один флейк не терял весь чанк. Повторяем только
    # временные сбои (5xx/429/сетевые); клиентские 4xx не повторяем.
    last_err = None
    for attempt in range(3):
        req = urllib.request.Request(
            args.endpoint,
            data=payload,
            headers={"Authorization": f"Bearer {key}",
                     "Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=900) as r:
                data = json.loads(r.read())
            msg = data["choices"][0]["message"]
            content = msg.get("content") or ""
            usage = data.get("usage", {})
            return chunk_name, content, usage, data.get("model")
        except urllib.error.HTTPError as e:
            if e.code < 500 and e.code != 429:
                raise
            last_err = e
        except (urllib.error.URLError, OSError) as e:
            last_err = e
        if attempt < 2:
            time.sleep(2 * (attempt + 1))
    if last_err is not None:
        raise last_err
    raise RuntimeError(f"ревью участка «{chunk_name}» не удалось: исчерпаны повторы")


def merge_findings(results):
    """results: list of (chunk_name, content). Сливает, перенумеровывая «## N.» подряд."""
    items = []
    for name, content in results:
        if not content or not content.strip():
            continue
        if "Замечаний нет" in content:
            continue
        for body in FINDING_HEAD.split(content)[1:]:
            body = body.strip()
            if body:
                items.append(body)
    if not items:
        return "Замечаний нет"
    return "\n\n".join(f"## {i}. {body}" for i, body in enumerate(items, 1)) + "\n"


def main():
    env = _scan.load_env(ENV_FILE)
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", default=os.getcwd(), help="каталог проекта (по умолчанию cwd)")
    ap.add_argument("--out", required=True, help="куда писать ревью")
    ap.add_argument("--findings", default=None,
                    help="файл с пунктами прошлого ревью для проверки (опционально)")
    ap.add_argument("--agreed", default=os.path.join(AI_DIR, ".agreed.md"),
                    help="принятые решения владельца — не переоткрывать")
    ap.add_argument("--debt", default=os.path.join(AI_DIR, ".debt.md"),
                    help="принятый долг — не выставлять как новые находки")
    ap.add_argument("--model", default=env.get("SCAN_MODEL", "~anthropic/claude-opus-latest"))
    ap.add_argument("--endpoint",
                    default=env.get("SCAN_API_URL", "https://routerai.ru/api/v1/chat/completions"))
    ap.add_argument("--effort", default=env.get("SCAN_EFFORT", "low"))
    ap.add_argument("--max-tokens", type=int, default=int(env.get("SCAN_MAX_TOKENS", "24000")))
    ap.add_argument("--workers", type=int, default=int(env.get("SCAN_WORKERS", "5")),
                    help="сколько участков ревьюить параллельно")
    ap.add_argument("--chunks", default=None,
                    help="фильтр участков: подстроки имён через запятую "
                         "(напр. 'лексер,фасад'); пусто = все")
    ap.add_argument("--files", default=None,
                    help="явный список файлов для одного участка (через запятую), "
                         "перекрывает CHUNKS/--chunks")
    ap.add_argument("--dry-run", action="store_true",
                    help="только собрать участки и показать их размеры, без запросов к API")
    args = ap.parse_args()

    project = os.path.abspath(args.dir)
    out = args.out if os.path.isabs(args.out) else os.path.join(project, args.out)

    agreed = _scan.read_if(args.agreed)
    debt = _scan.read_if(args.debt)
    findings = _scan.read_if(args.findings) if args.findings else ""

    chunk_specs = []
    if args.files:
        specs = [("явные файлы", [f.strip() for f in args.files.split(",") if f.strip()])]
    else:
        specs = CHUNKS
    want = None
    if args.chunks:
        want = [s.strip().lower() for s in args.chunks.split(",") if s.strip()]
    for name, paths in specs:
        if want and not any(w in name.lower() for w in want):
            continue
        files = expand_files(project, paths)
        if not files:
            print(f"WARN: участок «{name}» пуст, пропущен", file=sys.stderr)
            continue
        chunk_specs.append((name, files, dump_files(project, files)))

    print(f"map-reduce: {len(chunk_specs)} участков, workers={args.workers}",
          file=sys.stderr)
    for name, files, text in chunk_specs:
        print(f"  - {name}: {len(files)} файлов, {len(text)} символов", file=sys.stderr)

    if args.dry_run:
        print("dry-run: запросы к API не отправлялись", file=sys.stderr)
        return

    key = _scan.load_key("HERMES_CUSTOM_ROUTERAI_RU_API_KEY")

    results = []   # (chunk_name, content, usage, model)
    errors = []    # (chunk_name, error_text)
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as ex:
        futures = {ex.submit(review_chunk, args, key, name, text, agreed, debt, findings): name
                   for name, _files, text in chunk_specs}
        for fut in concurrent.futures.as_completed(futures):
            name = futures[fut]
            try:
                name, content, usage, model = fut.result()
                results.append((name, content, usage, model))
                print(f"[{name}] ok, {len(content or '')} chars", file=sys.stderr)
            except urllib.error.HTTPError as e:
                msg = f"HTTP {e.code}: {e.read().decode()[:300]}"
                errors.append((name, msg))
                print(f"[{name}] {msg}", file=sys.stderr)
            except Exception as e:  # noqa: BLE001
                errors.append((name, str(e)))
                print(f"[{name}] ОШИБКА: {e}", file=sys.stderr)

    # Стоимость учитываем в главном потоке (запись в файл не потокобезопасна).
    total_cost = 0.0
    total_usage = {}
    for _name, _content, usage, model in results:
        if usage is None:
            continue
        price.record_call(usage, model or args.model, args.endpoint, "S")
        total_cost += float(usage.get("cost") or 0)
        for k, v in usage.items():
            if isinstance(v, (int, float)):
                total_usage[k] = total_usage.get(k, 0) + v

    # Детерминированный порядок итога — по списку участков, а не по порядку завершения.
    order = {name: i for i, (name, _f, _t) in enumerate(chunk_specs)}
    results.sort(key=lambda r: order.get(r[0], 10**9))
    errors.sort(key=lambda e: order.get(e[0], 10**9))

    # Упавший участок — не молчаливый пропуск, а видимая находка в отчёте.
    # Заголовок «## 1.» нужен, чтобы merge_findings() не отбросил строку как бесформатную.
    for name, err in errors:
        results.append((name, f"## 1. Прочее\n\nОшибка ревью участка «{name}»: {err} — участок не проверен, проверь вручную.", None, None))

    merged = merge_findings([(n, c) for n, c, _u, _m in results])
    with open(out, "w") as f:
        f.write(merged)

    print(f"model:   {args.model}")
    print(f"chunks:  {len(results) - len(errors)} ok / {len(errors)} err")
    print(f"usage:   {json.dumps(total_usage, ensure_ascii=False)}")
    print(f"cost:    {total_cost:.2f} ₽")
    print(f"chars:   {len(merged)}")
    print(f"SAVED:   {out}")


if __name__ == "__main__":
    main()
