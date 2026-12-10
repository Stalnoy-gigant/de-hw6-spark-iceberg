# ДЗ 6. Пакетная обработка данных в PySpark и Apache Iceberg

Афанасьев Николай Игоревич, J3314. Вариант 1 «Программист, разработчик на 1С».

[Отчёт](report/report.pdf) · [Топ-10 из ДЗ 3 и ДЗ 6](results/top10_hw3.csv) · [История Gold](results/gold_snapshots.csv) · [Сравнение версий](results/gold_comparison.csv) · [Архив Silver и Gold](silver-gold-iceberg.tar.gz)

## Воспроизведение

Нужны Python 3.12 и Java 17. При необходимости задайте `JAVA_HOME`. Проверено на macOS ARM64, Spark 4.0.1, PyIceberg 0.10.0, Iceberg Spark Runtime 1.10.1 и SQLite JDBC 3.49.1.0.

Входные файлы берутся из предыдущих работ. Исходный CSV — `hw2/it_vacancies_2024.csv`. Независимая сверка использует `hw3/data/vacancies.jsonl`, который создаёт `hw3/src/prepare_data.py` из того же CSV. Сохранённые контрольные результаты находятся в [reference](reference/README.md).

Из корня этого проекта:

```bash
python3.12 -m venv .venv
.venv/bin/pip install -r requirements.txt
./fetch-jars.sh
.venv/bin/python src/pipeline.py ../hw2/it_vacancies_2024.csv \
  --hw3-jsonl ../hw3/data/vacancies.jsonl
.venv/bin/python src/pack.py
.venv/bin/python src/build_report.py
```

По умолчанию Spark работает в режиме `local[4]`. Для менее мощной машины можно передать `--master 'local[2]'`. Новый прогон требует пустого хранилища. Для эксперимента рядом с готовым результатом задайте `HW6_WAREHOUSE="$(mktemp -d /tmp/de-hw6-run.XXXXXX)"` для команды `pipeline.py` и передайте другую папку для `--results`.

## Слои и сверка

| Таблица | Содержимое |
|---|---|
| `bronze.vacancies` | Полный CSV, все 23 поля строковые. PyIceberg записывает Parquet и файлы метаданных Iceberg. |
| `silver.vacancies_1c` | Отбор варианта ДЗ 3 в PySpark, даты и числа, булев признак gross и упорядоченный массив уникальных навыков. Функция партиционирования Iceberg — `month(published_at)`. |
| `gold.skill_stacks` | Размер стека, массив навыков, число вакансий, число вакансий с пригодной зарплатой и точная медиана в рублях. Метка `hw3` соответствует порогу 30, текущая версия — порогу 10. |

Политика расчёта из ДЗ 3 использует среднее границ оклада или одну указанную границу. Рублёвый gross умножается на 0,87. Для пустого gross применяется историческое правило и сумма сохраняется. Зарплаты вне диапазона 15 000–1 000 000 ₽ и суммы в другой валюте исключаются из медианы. Такие вакансии продолжают учитываться в частоте стеков. Проверки и пропуски приведены в [summary.json](results/summary.json).

Топ-10 строится по числу всех вакансий с данным стеком по убыванию. При равенстве используется лексикографический порядок. `reconcile.py` проверяет весь результат в DuckDB по правилам ДЗ 3, отдельно сравнивает сохранённые частоты пар и зарплатные таблицы и сохраняет 30 строк сверки в CSV. Результаты каждого этапа также выведены в [журнал прогона](logs/run.log).

## Spark SQL и восстановление архива

PyIceberg записывает таблицы и ставит метку, а Spark SQL обращается к ним через Iceberg SparkCatalog и SQLite JDBC. Оба клиента используют имя каталога `lake` и одну базу SQLite. Примеры запросов:

```sql
SELECT * FROM lake.silver.vacancies_1c.partitions;
SELECT * FROM lake.gold.skill_stacks.snapshots;
SELECT * FROM lake.gold.skill_stacks.refs;
SELECT * FROM lake.gold.skill_stacks VERSION AS OF 'hw3';
SELECT * FROM lake.gold.skill_stacks;
```

Архив содержит `catalog.sqlite`, Silver, Gold, файлы Parquet и метаданные обеих версий Gold. Iceberg сохраняет полный путь к каждому файлу. Архив можно распаковать в любой каталог и открыть по стандартному пути `/tmp/de-hw6-iceberg-1c` через символическую ссылку. Если путь уже используется предыдущим прогоном, для восстановления используйте другую машину или освободите этот путь, сохранив прежнее хранилище.

```bash
archive_dir="$(mktemp -d /tmp/de-hw6-restore.XXXXXX)"
tar -xzf silver-gold-iceberg.tar.gz -C "$archive_dir"
ln -s "$archive_dir" /tmp/de-hw6-iceberg-1c
.venv/bin/python src/verify_lake.py --results "$archive_dir/verification"
```

В `results/` есть состав месячных партиций, история версий, метки, сравнение порогов и полный список стеков, у которых появилась медиана. `new_medians_examples.csv` содержит по три примера на каждый размер стека.

Результат повторного чтения из распакованного архива приведён в [журнале восстановления](logs/archive_restore.log).
