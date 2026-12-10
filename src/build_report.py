"""Render the report from the actual CSV and JSON outputs of the pipeline."""

import csv
import json
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.enums import TA_RIGHT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from lake import ROOT

RESULTS = ROOT / "results"
OUTPUT = ROOT / "report/report.pdf"
INK = colors.HexColor("#142C41")
GREY = colors.HexColor("#455C70")
TEAL = colors.HexColor("#146D6C")
LINE = colors.HexColor("#D7E4E7")
FAINT = colors.HexColor("#EDF5F6")
WIDTH = A4[0] - 96


def setup_fonts():
    choices = (
        ("/System/Library/Fonts/Supplemental/Arial.ttf", "/System/Library/Fonts/Supplemental/Arial Bold.ttf"),
        ("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"),
    )
    regular, bold = next((regular, bold) for regular, bold in choices if Path(regular).exists() and Path(bold).exists())
    pdfmetrics.registerFont(TTFont("Body", regular))
    pdfmetrics.registerFont(TTFont("Bold", bold))
    pdfmetrics.registerFontFamily("Body", normal="Body", bold="Bold")


def number(value):
    return f"{int(value):,}".replace(",", "\u00a0")


def salary(value):
    if value == "" or value is None:
        return "—"
    return f"{float(value):,.3f}".rstrip("0").rstrip(".").replace(",", "\u00a0").replace(".", ",")


def csv_items(name):
    with (RESULTS / name).open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def report():
    setup_fonts()
    summary = json.loads((RESULTS / "summary.json").read_text(encoding="utf-8"))
    quality, check, versions = (summary[key] for key in ("quality", "reconciliation", "versions"))
    top = csv_items("top10_hw3.csv")
    styles = {
        "title": ParagraphStyle("title", fontName="Bold", fontSize=30, leading=33, textColor=INK, spaceAfter=12),
        "heading": ParagraphStyle("heading", fontName="Bold", fontSize=19, leading=23, textColor=INK, spaceAfter=12),
        "sub": ParagraphStyle("sub", fontName="Bold", fontSize=12, leading=15, textColor=TEAL, spaceBefore=12, spaceAfter=6),
        "text": ParagraphStyle("text", fontName="Body", fontSize=10.3, leading=15, textColor=INK, spaceAfter=7),
        "small": ParagraphStyle("small", fontName="Body", fontSize=8.3, leading=11.2, textColor=GREY, spaceAfter=5),
        "cell": ParagraphStyle("cell", fontName="Body", fontSize=8.4, leading=10.2, textColor=INK),
        "num": ParagraphStyle("num", fontName="Body", fontSize=8.4, leading=10.2, textColor=INK, alignment=TA_RIGHT),
        "th": ParagraphStyle("th", fontName="Bold", fontSize=8.1, leading=10.3, textColor=colors.white),
        "th_num": ParagraphStyle("th_num", fontName="Bold", fontSize=8.1, leading=10.3, textColor=colors.white, alignment=TA_RIGHT),
    }
    story = []

    def p(value, style="text"):
        story.append(Paragraph(value, styles[style]))

    def table(header, rows, widths, numeric=()):
        data = [[Paragraph(escape(str(cell)), styles["th_num" if j in numeric else "th"])
                 for j, cell in enumerate(header)]]
        data.extend([Paragraph(escape(str(cell)), styles["num" if j in numeric else "cell"])
                     for j, cell in enumerate(row)] for row in rows)
        grid = Table(data, colWidths=widths, repeatRows=1, hAlign="LEFT")
        grid.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), INK),
            ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, FAINT]),
            ("LINEBELOW", (0, -1), (-1, -1), 0.6, LINE),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("TOPPADDING", (0, 0), (-1, -1), 5),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
            ("LEFTPADDING", (0, 0), (-1, -1), 8),
            ("RIGHTPADDING", (0, 0), (-1, -1), 8),
        ]))
        story.append(grid)
        story.append(Spacer(1, 8))

    def top_table(k):
        rows = [[r["rank"], r["stack"], number(r["vacancies_spark"]), number(r["with_salary_spark"]),
                 salary(r["median_spark"])] for r in top if int(r["stack_size"]) == k]
        table(["№", "Стек навыков", "Вакансий", "С окладом", "Медиана, руб."],
              rows, [32, WIDTH - 248, 61, 69, 86], (0, 2, 3, 4))

    p("Домашняя работа № 6", "sub")
    p("Пакетная обработка<br/>больших данных", "title")
    p("Афанасьев Николай Игоревич · J3314")
    p("Вариант 1 «Программист, разработчик на 1С»")
    story.append(Spacer(1, 10))
    table(["Слой", "Таблица Iceberg", "Строк", "Назначение"], [
        ["Bronze", "bronze.vacancies", number(summary["bronze_rows"]), "ИТ-вакансии из полного CSV"],
        ["Silver", "silver.vacancies_1c", number(quality["silver_rows"]), "Очищенный сегмент"],
        ["Gold", "gold.skill_stacks", number(sum(r["stacks"] for r in versions["by_size"])), "Статистика по стекам из 1–3 навыков"],
    ], [59, 150, 67, WIDTH - 276], (2,))
    p("Bronze", "sub")
    p("Исходный it_vacancies_2024.csv прочитан как CSV с поддержкой многострочных полей. "
      "PyIceberg записал 23 строковых поля в Parquet, сохранив пустые строки. Таблицы и версии "
      "хранятся локально, их метаданные регистрируются в каталоге SQLite.")
    p("Silver", "sub")
    p("PySpark оставил вакансии роли «Программист, разработчик» с упоминанием 1С в названии "
      "или в начале навыка. Навыки разделены по точке с запятой, очищены от крайних пробелов, "
      "приведены к нижнему регистру, отсортированы и очищены от дублей. Идентификаторы вакансии "
      "и работодателя приведены к BIGINT, даты к DATE, границы оплаты к DECIMAL, а gross к BOOLEAN. "
      "ИНН и ОГРН остались строками как идентификаторы. Silver разбит по month(published_at).")
    p("Gold", "sub")
    p("Из упорядоченного массива PySpark строит сочетания с возрастающими позициями, поэтому одна "
      "вакансия учитывается в каждом своём стеке один раз. Витрина хранит число всех вакансий, "
      "число пригодных окладов и точную медиану по пригодным значениям. Для чётной выборки "
      "берётся среднее двух центральных значений. Порог применяется к числу вакансий с окладом.")
    p("Среда запуска: Spark 4.0.1 в local[4], Java 17, PyIceberg 0.10.0 и SQLite.", "small")

    story.append(PageBreak())
    p("Качество данных и партиции Silver", "heading")
    p("Для оклада с двумя границами используется их среднее, с одной границей используется указанная сумма. "
      "Для gross применяется коэффициент 0,87, как в ДЗ 3. Для трёх рублёвых окладов с пустым gross "
      "сумма сохранена по историческому правилу. Расчёт медианы использует только пригодные оклады "
      "в рублях в диапазоне 15 000–1 000 000 руб.")
    rules = [
        ("Обязательные поля", "Положительный ID, непустые название и регион", "required_fields"),
        ("Дата публикации", "Разбирается как дата, не раньше 2000 года и не позже дня запуска", "publication_date"),
        ("Массив навыков", "Нет пустых элементов, повторов и крайних пробелов, регистр нормализован", "normalized_skills"),
        ("Границы оклада", "Указанные значения разбираются, положительны и стоят в правильном порядке", "salary_bounds"),
        ("Валюта и gross", "Указанный оклад в рублях, заполненный gross разбирается как boolean", "salary_currency_and_tax"),
        ("Оклад на руки", "В пределах от 15 000 до 1 000 000 руб. после пересчёта", "salary_net_range"),
        ("Уникальность", "Каждый ID вакансии встречается один раз в очищенном сегменте", "duplicate_ids"),
    ]
    table(["Проверка", "Что проверяется", "Нарушений"],
          [[title, meaning, number(quality[key])] for title, meaning, key in rules],
          [120, WIDTH - 198, 78], (2,))
    p(f"Silver содержит {number(quality['silver_rows'])} вакансий. Оклад участвует в расчёте у "
      f"{number(quality['with_salary'])} вакансии. У {number(quality['empty_skill_lists'])} вакансий пустой список навыков. "
      "Они остаются в Silver. Вакансии с иностранной валютой или выбросом зарплаты остаются в частотах.")
    p(f"У {number(quality['after_snapshot_date'])} вакансий published_at позже snapshot_date. "
      "Строгое сравнение полей в первом прогоне уменьшило выборку. В итоговом прогоне "
      "это расхождение учитывается отдельно, а партиция определяется по валидной дате публикации.", "small")
    month_items = versions["silver_partitions"]
    table(["Месяц", "Вакансий", "Файлов", "Месяц", "Вакансий", "Файлов"], [
        [a["month"][:7], number(a["record_count"]), a["file_count"], b["month"][:7], number(b["record_count"]), b["file_count"]]
        for a, b in zip(month_items[:5], month_items[5:])
    ], [WIDTH / 6] * 6, (1, 2, 4, 5))

    story.append(PageBreak())
    p("Сверка с ДЗ 3", "heading")
    p("Топ-10 в каждом разрезе отсортирован по числу вакансий по убыванию, при равенстве — по названию "
      "стека. Все 30 позиций совпали по составу, порядку, числу вакансий и медиане. "
      "Таблицы ниже содержат одинаковые значения для обоих расчётов.")
    p("Одиночные навыки", "sub")
    top_table(1)
    p("Пары", "sub")
    top_table(2)

    story.append(PageBreak())
    p("Тройки и проверка полной витрины", "heading")
    top_table(3)
    table(["Размер стека", "Стеков", "Расхождений в частоте", "Расхождений в числе окладов", "Расхождений в медиане"],
          [[r["stack_size"], number(r["stacks"]), r["frequency_diff"], r["salaried_diff"], r["median_diff"]]
           for r in check["by_size"]], [73, 77, 104, 132, WIDTH - 386], (1, 2, 3, 4))
    p("Частоты и медианы проверены повторным расчётом запросов ДЗ 3 в DuckDB по сохранённому JSONL. "
      f"Повторный расчёт совпал с {number(check['saved_hw3_exports']['pairs_frequency']['rows'])} строками "
      "архивного CSV частот пар, с зарплатными выгрузками пар и троек и с таблицей общих показателей.")
    p("При проверке округление отдельных сумм до копеек перед агрегацией изменило медиану одной тройки "
      "с 52 окладами (1с: зарплата и управление персоналом | 1с: управление торговлей | создание конфигурации 1с): "
      "125 000,150 руб. вместо 125 000,1475 руб. В итоговом расчёте дробные доли копейки сохраняются до медианы. "
      "Сравнение выполнено с допуском 0,001 руб., поскольку витрина хранит три десятичных знака.")

    story.append(PageBreak())
    p("Снапшоты Gold и Spark SQL", "heading")
    p("После сверки снапшот с порогом 30 получил тег hw3. Перезапись Gold применила порог 10 к тем же "
      "агрегатам. Строки ниже получены из метатаблицы Iceberg через Spark SQL.")
    table(["Дата и время UTC", "Снапшот", "Родитель", "Операция", "Порог"], [
        [r["committed_at_utc"].replace("T", " ")[:19], r["snapshot_id"], r["parent_id"] or "—",
         r["operation"], r["min_with_salary"] or "—"] for r in versions["snapshots"]
    ], [123, 117, 117, 74, WIDTH - 431], (4,))
    p(f"Тег hw3 → {versions['refs']['hw3']}. Ветка main → {versions['refs']['main']}. "
      "PyIceberg записал операции delete и append в одной транзакции overwrite.", "small")
    table(["Размер стека", "С медианой при 30", "С медианой при 10", "Появилось медиан", "Изменилось прежних медиан"],
          [[r["stack_size"], number(r["medians_30"]), number(r["medians_10"]), number(r["newly_visible"]),
            number(r["changed_existing"])] for r in versions["by_size"]],
          [80, 103, 103, 103, WIDTH - 389], (1, 2, 3, 4))
    p(f"Медиана стала доступна ещё для {number(sum(r['newly_visible'] for r in versions['by_size']))} стеков.", "small")
    examples = csv_items("new_medians_examples.csv")
    first_by_size = {k: next(r for r in examples if int(r["stack_size"]) == k) for k in (1, 2, 3)}
    table(["Пример стека", "С окладом", "Медиана при 30", "Медиана при 10, руб."], [
        [row["stack"], number(row["new_with_salary"]), salary(row["old_median"]), salary(row["new_median"])]
        for row in first_by_size.values()
    ], [WIDTH - 226, 59, 79, 88], (1, 2, 3))
    p("Усложнение", "sub")
    p("Выбран Spark SQL, чтобы аналитические запросы и чтение истории работали по именам таблиц из "
      "того же SQLite-каталога, который использует PyIceberg. Потребовалось согласовать имя каталога lake, "
      "схему JDBC V0 и версии Spark Runtime и SQLite JDBC. Через SQL проверены месячные партиции Silver, "
      "снапшоты, метки и обе версии Gold, включая SELECT … VERSION AS OF 'hw3'. Число строк обеих версий "
      "также проверено через PyIceberg. Частоты стеков и числа пригодных окладов совпали между версиями.")
    p('Код, выводы запросов и архив silver-gold-iceberg.tar.gz находятся в репозитории. '
      'Архив содержит SQLite, Parquet, манифесты Silver и обе версии Gold. '
      'После распаковки шесть контрольных CSV побайтово совпали с результатами основного прогона.', "small")
    p('<link href="https://iceberg.apache.org/docs/latest/spark-queries/" color="#146D6C">'
      'Документация Apache Iceberg по SQL-запросам и чтению версий</link>', "small")

    def footer(canvas, doc):
        canvas.setStrokeColor(LINE)
        canvas.line(42, 42, A4[0] - 42, 42)
        canvas.setFont("Body", 8)
        canvas.setFillColor(GREY)
        canvas.drawString(42, 27, "Инженерия данных / ДЗ 6")
        canvas.drawRightString(A4[0] - 42, 27, str(doc.page))

    SimpleDocTemplate(
        str(OUTPUT), pagesize=A4, topMargin=40, bottomMargin=58, leftMargin=42, rightMargin=42,
        title="Пакетная обработка больших данных", author="Афанасьев Николай Игоревич",
    ).build(story, onFirstPage=footer, onLaterPages=footer)
    print(OUTPUT)


if __name__ == "__main__":
    report()
