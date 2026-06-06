from abc import ABC, abstractmethod
from typing import Any, Protocol

class DataProcessor(ABC):
    def __init__(self) -> None:
        self._data : list[tuple[int, str]] = []
        self._rank = -1
        self._processed = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        return self._data.pop(0)

class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, (int, float)):
            return True 
        
        if isinstance(data, list):
            return all(isinstance(x, (int, float)) for x in data)
        
        return False
    
    def ingest(self,
               data: int | float | list[int | float]
               ) -> None:

            if not self.validate(data):
                raise Exception("Got exception: Improper numeric data")
            
            if isinstance(data, (int, float)):
                self._rank += 1
                self._processed += 1
                self._data.append((self._rank, str(data)))
            
            else:
                for x in data:
                    self._rank += 1
                    self._processed += 1
                    self._data.append((self._rank, str(x)))

                

class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True 
        
        if isinstance(data, list):
            return all(isinstance(x, str) for x in data)
        
        return False
    
    def ingest(self,
               data: str | list[str]
               ) -> None:

            if not self.validate(data):
                raise Exception("Got exception: Improper string data")
            
            if isinstance(data, str):
                self._rank += 1
                self._processed += 1
                self._data.append((self._rank, data))
            
            else:
                for x in data:
                    self._rank += 1
                    self._processed += 1
                    self._data.append((self._rank, x))


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, dict):
            return (
                "log_level" in data
                and "log_message" in data
                and isinstance(data["log_level"], str)
                and isinstance(data["log_message"], str)
            )
        if isinstance(data, list):
            if all(isinstance(x, dict) for x in data):
                for x in data:
                    if not (
                        "log_level" in x
                        and "log_message" in x
                        and isinstance(x["log_level"], str)
                        and isinstance(x["log_message"], str)
                    ):
                        return False
                return True
        return False
    
    def ingest(self,
               data: dict[str, str] | list[dict[str, str]]
               ) -> None:

            if not self.validate(data):
                raise Exception("Got exception: Improper log data")
            
            if isinstance(data, dict):
                self._rank += 1
                self._processed += 1
                self._data.append(
                    (self._rank,
                     f"{data['log_level']}: {data['log_message']}")
                )
            
            else:
                for x in data:
                    self._rank += 1
                    self._processed += 1
                    self._data.append(
                        (self._rank,
                         f"{x['log_level']}: {x['log_message']}")
                    )


class DataStream:
    def __init__(self):
        self._processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self._processors.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        for element in stream:
            handle = False
            for proc in self._processors:
                if proc.validate(element):
                    proc.ingest(element)
                    handle = True
                    break
            if not handle:
                print(
                    f"DataStream error - "
                    f"Can't process element in stream: "
                    f"{element}"
                )



    
    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if not self._processors:
            print("No processor found, no data\n")
        else:
            for proc in self._processors:
                name = proc.__class__.__name__
                print(
                    f"{name}: "
                    f"total {proc._processed} items processed,"
                    f"remaining {len(proc._data)} on processor"
                )
            print()

class ExportPluging(Protocol):
    def process_output(self, data: list[tuple[int, str]]) -> None:
        ...

class CSVplugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        
        


def main() -> None:
    print("=== Code Nexus - Data Stream ===\n")
    print("Initialize Data Stream ...")
    stream = DataStream()
    stream.print_processors_stats()

    num = NumericProcessor()
    text = TextProcessor()
    log = LogProcessor()

    stream.register_processor(num)

    data_list = ['Hello world',
                 [3.14, -1, 2.71],
                 [{'log_level': 'WARNING', 'log_message': 'Telnet access! Use ssh instead'},
                  {'log_level': 'INFO', 'log_message': 'User wil is connected'}],
                 42,
                 ['Hi', 'five']]
    
    stream.process_stream(data_list)
    stream.print_processors_stats()
    
    print("Registering other data processors")
    stream.register_processor(text)
    stream.register_processor(log)

    stream.process_stream(data_list)
    stream.print_processors_stats()

    print(
        "Consume some elements from the data processors:"
        " Numerics 3, text 2, log 1"
    )
    for i in range(3): num.output()
    for i in range(2): text.output()
    log.output()
    stream.print_processors_stats()
    

if __name__ == "__main__":
    main()
