# PyFlow - laboratoria 1 i 2

Pakiet dla Pythona 3.11+ w układzie `src/`: modele zadań, walidacja DAG,
planowanie i synchroniczne wykonanie workflowu.

## Instalacja i testy

```powershell
git clone https://github.com/Player550/pyflow.git
cd pyflow
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m pytest
```

Po aktywowaniu środowiska wystarczy `python -m pytest`. Katalog `.venv/`
i pliki robocze są ignorowane przez Git. Testy obejmują modele, grafy,
przepływ wyników, awarie, czasy i integrację CSV -> JSON wraz ze skryptem CLI.

## Przykład użycia

```python
from pyflow import Task, Workflow, run, format_report
from pyflow import topological_order, execution_layers

workflow = Workflow()
workflow.add_task(Task("source", lambda inputs, params: params["value"], params={"value": 3}))
workflow.add_task(Task("double", lambda inputs, params: inputs["source"] * 2,
                       frozenset({"source"})))
workflow.validate()
assert topological_order(workflow) == ["source", "double"]
assert execution_layers(workflow) == [["source"], ["double"]]
result = run(workflow)
assert result.outputs == {"source": 3, "double": 6}
assert result.succeeded
print(format_report(result))
```

## Modele i planowanie

`Task` jest zamrożoną dataclass: nazwa, funkcja, zależności, parametry i opcjonalny
opis. Zależności są kopiowane do `frozenset`; parametry są kopiowane głęboko
przy konstrukcji i odczycie. Ich wartości muszą obsługiwać `copy.deepcopy`.
Mapowanie parametrów jest tylko do odczytu, a zmiany jego zagnieżdżonych wartości
nie zmieniają definicji zadania. `Workflow.tasks` jest mapowaniem tylko do odczytu.

Pusta nazwa, zależność od siebie, niewywoływalna funkcja i duplikat powodują
`WorkflowValidationError`. Zależności do zadań dodanych później są dozwolone.
`validate()` i obie funkcje planujące sprawdzają kompletność grafu oraz cykle.
Diagnostyka cyklu wskazuje zadania zablokowane przez cykl, również jego potomków.

Planer stosuje algorytm Kahna. Sortowanie topologiczne wybiera z kopca minimalnego
alfabetycznie najmniejsze gotowe zadanie. Warstwy przetwarzają cały bieżący zbiór
gotowych zadań i sortują każdą warstwę. Dla V zadań i E zależności pamięć wynosi
O(V + E), a czas O(V log V + E log V), uwzględniając sortowanie nazw i zależności
dla deterministycznej diagnostyki. Sam algorytm Kahna bez sortowania ma czas
O(V + E). Koszt kopiowania parametrów jest odrębny.

## Kontrakt wykonania

`run(workflow)` korzysta z publicznego `topological_order`, który waliduje cały
graf przed pierwszym wywołaniem zadania. Funkcja `function(inputs, params)`
otrzymuje dokładnie wyniki bezpośrednich zależności oraz kopię swoich parametrów.
Funkcje muszą być synchroniczne; silnik nie obsługuje korutyn. Wyniki są
przekazywane bez kopiowania, więc funkcje nie powinny modyfikować otrzymanych
wartości współdzielonych przez kilka zadań.

`RunResult.outputs` zawiera wyłącznie wyniki udanych zadań (również `None`).
`task_states` mapuje każdą nazwę na `TaskState`: status, wynik `output`, wyjątek
`error`, czasy `started_at`, `finished_at`, `duration` i niespełnione zależności
`skipped_dependencies`. `RunResult.duration` mierzy cały przebieg, łącznie
z planowaniem. Czasy pochodzą z `time.perf_counter`, są monotoniczne i nie są
datami kalendarzowymi. Pusty workflow kończy się sukcesem i pustymi mapowaniami.

Statusy: `PENDING` przed wykonaniem, `RUNNING` podczas wywołania, `SUCCEEDED`
po sukcesie, `FAILED` po wyjątku, `SKIPPED` gdy bezpośrednia zależność zawiodła
lub została pominięta. Pominięte zadanie nie ma czasów ani wyniku; jego czas
w raporcie oznaczono `-`, ponieważ nie było wykonywane.

## Polityka błędów

Po awarii silnik kończy wszystkie możliwe niezależne zadania, a zależne pomija,
również przechodnio. Po zakończeniu zgłasza `TaskExecutionError` dla pierwszej
awarii w kolejności wykonania. Wyjątek ma `task_name`, `original_error`, pełny
`result` i oryginalną przyczynę `__cause__`. Wszystkie awarie są dostępne
w `result.task_states`, również gdy zawiedzie kilka niezależnych zadań.
`KeyboardInterrupt` i `SystemExit` nie są przechwytywane. Błędna definicja grafu
zgłasza `WorkflowValidationError` przed wykonaniem.

```python
from pyflow import TaskExecutionError

try:
    result = run(workflow)
except TaskExecutionError as error:
    result = error.result
    print(error.task_name, error.original_error)
print(format_report(result))
```

`format_report(result)` zwraca tekst z czasem każdego wykonanego zadania,
statusem, diagnostyką i czasem całego przebiegu, nie modyfikując wyników.
Modele grafu są w `models.py`, planer w `graph.py`, modele raportu
w `execution.py`, silnik w `engine.py`, a formatter w `reporting.py`.

## Przykład CSV -> JSON

Z katalogu projektu, po instalacji pakietu:

```powershell
.\.venv\Scripts\python.exe examples/csv_report.py --output report.json --timings run_report.txt
```

Przykład nie używa sieci. Domyślne dane to `examples/sales.csv`; własny plik
można podać przez `--input`. Kolejne zadania odczytują CSV, czyszczą rekordy,
agregują przychody i zapisują JSON. Walidacja wymaga nagłówka
`product,quantity,unit_price`, niepustej nazwy produktu, dodatniej całkowitej
ilości i nieujemnej, skończonej ceny z najwyżej dwoma miejscami po przecinku.
Błędne rekordy są pomijane i zliczane; błędny nagłówek powoduje awarię.
Obliczenia pieniężne korzystają z `Decimal`; JSON przechowuje kwoty jako napisy.

Dla przykładowego CSV wynik to 3 poprawne i 2 odrzucone rekordy, Kawa: 37.50,
Herbata: 24.00, łącznie 61.50. JSON jest deterministyczny; czasy w osobnym
raporcie tekstowym zmieniają się między uruchomieniami. Test integracyjny
sprawdza zarówno API przykładu, jak i uruchomienie skryptu oraz oba pliki wyjściowe.
