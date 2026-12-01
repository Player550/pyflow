# PyFlow - laboratorium 1

Instalowalny pakiet w układzie `src/`, wymagający Pythona 3.11+.
Definiuje zadania, waliduje DAG i planuje wykonanie. Silnik wykonawczy
nie należy do zakresu tego laboratorium.

## Instalacja (PowerShell)

```powershell
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m pytest
```

Po aktywowaniu środowiska testy można uruchomić jako `python -m pytest`.
Środowisko `.venv/` jest ignorowane przez Git.

## Przykład

```python
from pyflow import Task, Workflow, execution_layers, topological_order

def extract(inputs, params):
    return params["values"]

def clean(inputs, params):
    return [value * params["factor"] for value in inputs["extract"]]

def report(inputs, params):
    return {"a": inputs["clean_a"], "b": inputs["clean_b"]}

workflow = Workflow()
workflow.add_task(Task("extract", extract, params={"values": [1, 2, 3]}))
workflow.add_task(Task("clean_a", clean, frozenset({"extract"}), {"factor": 2}))
workflow.add_task(Task("clean_b", clean, frozenset({"extract"}), {"factor": 3}))
workflow.add_task(Task("report", report, frozenset({"clean_a", "clean_b"})))
workflow.validate()
print(topological_order(workflow))
# ['extract', 'clean_a', 'clean_b', 'report']
print(execution_layers(workflow))
# [['extract'], ['clean_a', 'clean_b'], ['report']]
```

`inputs` zawiera wyniki tylko bezpośrednich zależności, a `params` parametry
danego zadania. Funkcje planujące nie wykonują funkcji zadań.

## Model i walidacja

`Task` to zamrożona dataclass z opcjonalnym opisem. Zależności są kopiowane
do `frozenset`, a parametry są kopiowane głęboko przy konstrukcji i odczycie.
Wartości parametrów muszą obsługiwać `copy.deepcopy`. Zwrócone mapowanie
parametrów jest tylko do odczytu, a zmiany w jego zagnieżdżonych wartościach
nie zmieniają definicji zadania.

Pusta nazwa, zależność od siebie, niewywoływalna funkcja i duplikat powodują
`WorkflowValidationError`. Zależności do zadań dodanych później są dozwolone;
`validate()` oraz obie funkcje planujące sprawdzają kompletność grafu i cykle.
Diagnostyka cyklu podaje zadania zablokowane przez cykl, w tym jego potomków.

## Algorytm i złożoność

Algorytm Kahna zlicza niespełnione zależności i usuwa gotowe wierzchołki.
Sortowanie topologiczne wykorzystuje kopiec minimalny: w każdym kroku wybiera
alfabetycznie najmniejszą gotową nazwę. Warstwy przetwarzają jednocześnie
cały bieżący zbiór gotowych wierzchołków, sortując każdą warstwę.
Niezerowe stopnie po zakończeniu oznaczają cykl.

Dla V zadań i E zależności pamięć planowania wynosi O(V + E).
Czas obu funkcji to O(V log V + E log V), uwzględniając sortowanie nazw
i zbiorów zależności dla deterministycznej diagnostyki (sam algorytm Kahna
bez sortowania ma czas O(V + E)). Koszt kopiowania parametrów jest odrębny.

## Repozytorium

Projekt: https://github.com/Player550/pyflow

```powershell
git clone https://github.com/Player550/pyflow.git
cd pyflow
```
