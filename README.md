# PyFlow - laboratoria 1, 2, 3 i 4

Pakiet dla Pythona 3.11+ w układzie `src/`: modele zadań, walidacja DAG,
planowanie oraz synchroniczne i asynchroniczne wykonanie workflowu. Wersja 0.4.0
udostępnia także komendę `pyflow` opartą na standardowym `argparse`.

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
## Współbieżność, retry i timeout (laboratorium 3)

```python
import asyncio
from pyflow import Task, Workflow, async_run, format_report

async def fetch(inputs, params):
    await asyncio.sleep(0)
    return params["value"]

workflow = Workflow()
workflow.add_task(Task("a", fetch, params={"value": 3}, retries=2, timeout=1.0))
workflow.add_task(Task("b", lambda inputs, params: 4, timeout=1.0))
workflow.add_task(Task("sum", lambda inputs, params: sum(inputs.values()),
                       frozenset({"a", "b"})))
result = asyncio.run(async_run(workflow, max_concurrency=2, base_delay=0.1))
assert result.outputs["sum"] == 7
print(format_report(result))
```

W istniejącej pętli zdarzeń użyj `await async_run(...)`, zamiast `asyncio.run`.
Wynikiem jest ten sam `RunResult` co w silniku synchronicznym. Silnik wywołuje
publiczne `execution_layers`; kolejna warstwa zaczyna się dopiero po zakończeniu
całej poprzedniej. Wyniki i stany są scalane w kolejności nazw po zebraniu warstwy.
Semafor obejmuje całe wykonanie zadania, łącznie z retry i backoffem.
`max_concurrency` musi być dodatnią liczbą całkowitą; domyślnie wynosi 4.

Funkcje `async def` i obiekty z asynchronicznym `__call__` są wywoływane w pętli
i oczekiwane. Pozostałe callable są wywoływane przez `asyncio.to_thread`.
Silnik sprawdza także zwrócony obiekt przez `inspect.isawaitable`: dzięki temu
obsługuje dekoratory synchroniczne zwracające korutynę oraz `functools.partial`.
Dekorator, który sam wykonuje blokujący kod wewnątrz `async def`, nadal musi
zadbać o jego przeniesienie do wątku. Callable nie muszą mieć zwykłego podpisu,
ale muszą przyjmować dwa argumenty kontraktu: `inputs` i `params`.

`Task.retries` jest liczbą dodatkowych prób (domyślnie 0), a `timeout` dodatnim,
skończonym limitem sekund dla pojedynczej próby albo `None`. Błędy konfiguracji
są odrzucane przed wykonaniem. Łączna liczba prób wynosi najwyżej `retries + 1`.
Ponawiane są zwykłe wyjątki wykonania oraz timeouty; błędy grafu i anulowanie
nie podlegają retry. Po wyczerpaniu prób obowiązuje polityka z labu 2:
zależne kroki są pomijane, niezależne gałęzie kończą pracę, a końcowy
`TaskExecutionError` udostępnia pełny raport i łańcuch przyczyny.

Domyślny backoff wynosi `base_delay * 2**attempt`, gdzie `attempt` zaczyna się
od 0 po pierwszej awarii. Dodatkowa polityka `retry_policy="fixed"` stosuje
stałe `base_delay`. Opóźnienie musi być nieujemne i skończone. Testy mogą ustawić
`base_delay=0` albo wstrzyknąć asynchroniczną funkcję `sleep(delay)`; testy obu
polityk zapisują opóźnienia bez rzeczywistego czekania.

Timeout korutyny anuluje jej bieżącą próbę. Wątku Pythona nie można bezpiecznie
zatrzymać: po przekroczeniu timeoutu silnik czeka na zakończenie wywołania sync,
zachowując semafor, i dopiero potem zapisuje `TimeoutError` lub ponawia próbę.
Dlatego czas zakończenia funkcji sync może przekroczyć jej timeout; nie jest to
twardy limit czasu całego przebiegu. Nie dochodzi jednak do nakładania się jej
prób ani przekroczenia limitu fizycznie działających wywołań. Funkcje blokujące
powinny mieć własne limity operacji; do wymuszonego zatrzymania potrzebne byłyby
osobne procesy. Anulowanie również czeka na posprzątanie rozpoczętych wątków.

`asyncio.CancelledError` jest propagowany, a pozostałe zadania bieżącej warstwy
są anulowane i oczekiwane. Nie jest zamieniany na `FAILED` ani ponawiany.
`TaskState.attempts` podaje liczbę wywołań, `attempt_errors` przechowuje błędy
kolejnych nieudanych prób, a `error` wyłącznie końcową awarię. Udane zadanie
po retry ma `error=None`; pominięte ma 0 prób. Raport tekstowy zawiera próby
i końcowy błąd. Czas zadania obejmuje próby, backoff i sprzątanie, ale nie czas
oczekiwania na semafor; czas całego przebiegu obejmuje również to oczekiwanie.

`run` zachowuje kontrakt z labu 2: wykonuje funkcje synchroniczne po jednej próbie,
bez egzekwowania timeout i retry. Te ustawienia obsługuje `async_run`, również
dla workflowów zawierających wyłącznie funkcje synchroniczne.

Testy z `tests/test_async_engine.py` nie wymagają sieci ani dodatkowej wtyczki
do pytest: korzystają z `asyncio.run`, kontrolowanych zdarzeń i krótkich timeoutów.
Sprawdzają limit i barierę warstw, callable i dekoratory, obie polityki retry,
timeout, anulowanie, sprzątanie wątków oraz pomijanie zależnych zadań.
## CLI i instalacja użytkownika (laboratorium 4)

Powyższe `pip install -e ".[dev]"` jest instalacją deweloperską editable:
zmiany w `src/` są widoczne od razu. Użytkownik może zainstalować pakiet zwyczajnie,
z katalogu sklonowanego repozytorium:

```powershell
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install .
.\.venv\Scripts\Activate.ps1
pyflow --help
pyflow validate examples/sales_workflow.py
pyflow plan examples/sales_workflow.py
pyflow run examples/sales_workflow.py --max-concurrency 4
```

Jeżeli aktywacja środowiska nie jest dostępna, zamiast `pyflow` użyj
`.\.venv\Scripts\pyflow.exe` albo `.\.venv\Scripts\python.exe -m pyflow`.
Na Linux/macOS odpowiednikiem katalogu `Scripts` jest `bin`.
Do uruchomienia całego zestawu testów wystarczy jedna komenda `python -m pytest`,
po instalacji zależności testowych przez `python -m pip install ".[dev]"`.

`validate` buduje i waliduje definicję bez wykonywania funkcji zadań.
`plan` pokazuje deterministyczną kolejność i warstwy. `run` korzysta z `async_run`,
więc obsługuje funkcje sync i async, retry, timeout oraz limit współbieżności.
Wypisuje status każdego zadania, liczbę prób, diagnostykę i status całego przebiegu.
`--verbose` można podać przed podkomendą lub po niej, np.:

```powershell
pyflow --verbose run examples/sales_workflow.py --max-concurrency 2
```

Zwięzłe podsumowanie i plan trafiają na stdout, a komunikaty błędów na stderr.
Bez `--verbose` CLI nie wypisuje tracebacków. Szczegóły ładowania i pełne
łańcuchy wyjątków zapisuje logger `pyflow.cli` na stderr na poziomie DEBUG
po włączeniu `--verbose`. Biblioteka nie konfiguruje logowania przy imporcie.

Stabilne kody zakończenia:

| Kod | Znaczenie |
| --- | --- |
| 0 | Sukces, także pusty workflow |
| 2 | Błędne argumenty, brak pliku, błąd importu lub brak funkcji budującej |
| 3 | Błędna definicja grafu lub niepoprawny typ wyniku funkcji budującej |
| 4 | Co najmniej jedno zadanie zakończyło się awarią |
| 130 | Przerwanie przez użytkownika (Ctrl+C) |

## Format pliku workflowu

CLI przyjmuje ścieżkę do zaufanego pliku `.py`, który udostępnia bezargumentową
funkcję `build_workflow()` zwracającą `Workflow`. Plik może importować moduły
z własnego katalogu; podczas ładowania katalog ten jest tymczasowo dodany do
`sys.path`. Funkcje zadań powinny być definiowane lub importowane w tym module.
Budowanie definicji nie powinno wykonywać pracy należącej do zadań.

```python
from pyflow import Task, Workflow

def build_workflow() -> Workflow:
    workflow = Workflow()
    workflow.add_task(Task("hello", lambda inputs, params: "gotowe"))
    return workflow
```

`examples/sales_workflow.py` adaptuje pipeline z labu 2 do tego formatu.
Odczytuje dołączony `sales.csv`, a `report.json` zapisuje w bieżącym katalogu
uruchomienia CLI. Oczekiwany wynik jest w `examples/expected_report.json`:
3 przyjęte rekordy, 2 odrzucone i łączna kwota 61.50. Przykład działa offline.
Sama walidacja i podgląd planu nie zapisują raportu JSON.

## Architektura i znane ograniczenia

Modele, planowanie, wykonanie, formatowanie i CLI są osobnymi modułami.
Planer jest jedynym miejscem obsługi zależności grafu; oba silniki korzystają
z jego publicznego API. CLI tylko ładuje definicję, wybiera operację i tłumaczy
wynik lub wyjątek na komunikat i kod wyjścia. Dzięki temu API jest użyteczne
również bez terminala, a testy silnika nie zależą od formatowania CLI.

- Pliki workflowu to wykonywalny Python, nie format bezpiecznych danych.
  Ładuj wyłącznie zaufane pliki; import i `build_workflow()` mogą mieć skutki uboczne.
- Workflow jest budowany w pamięci, bez zapisu stanu, cache, checkpointów
  ani wznowienia po zamknięciu procesu. Bieżące wyniki mogą być dowolnymi obiektami
  Pythona; nie są automatycznie serializowane.
- Funkcje sync działają w wątkach i nie można ich bezpiecznie przerwać; opis
  timeoutu i anulowania z labu 3 obowiązuje również w CLI. Korutyny wymagają
  współpracującego anulowania. Retry może powtórzyć skutki uboczne zadania,
  dlatego ponawiane operacje powinny być idempotentne.
- Limit współbieżności dotyczy jednego przebiegu. Bariera warstw może opóźniać
  gotowe zadanie do zakończenia wolniejszej, niezależnej gałęzi tej samej warstwy.
- Nie zmieniaj definicji workflowu podczas wykonania ani współdzielonych
  mutowalnych wyników bez własnej synchronizacji.
- Instalacja buduje komendę dla bieżącego środowiska Pythona. Repozytorium
  zawiera przykład i dane; sam wheel instaluje bibliotekę oraz CLI.
