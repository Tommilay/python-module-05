from abc import ABC, abstractmethod
from typing import Any

class DataProcessor(ABC):
    def __init__(self) -> None:
        self._data : list[tuple[int, str]] = []
        self._rank = -1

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
                self._data.append((self._rank, str(data)))
            
            else:
                for x in data:
                    self._rank += 1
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
                self._data.append((self._rank, data))
            
            else:
                for x in data:
                    self._rank += 1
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
                self._data.append(
                    (self._rank,
                     f"{data['log_level']}: {data['log_message']}")
                )
            
            else:
                for x in data:
                    self._rank += 1
                    self._data.append(
                        (self._rank,
                         f"{x['log_level']}: {x['log_message']}")
                    )



def main() -> None:
    print("=== Code Nexus - Data Processor ===\n")
    print("Testing Numeric Processor ...")
    num = NumericProcessor()
    a = 42
    b = "Hello"
    c = "foo"
    print(f" Trying to validate '{a}': {num.validate(a)}")
    print(f" Trying to validate '{b}': {num.validate(b)}")
    print(f" Test invalid ingestion of string '{c}' without prior validation:")
    try:
        num.ingest(c)
    except Exception as e:
        print(f" {e}")
    data_num = [1, 2, 3, 4, 5]
    print(f" Processing data: {data_num}")
    try:
        num.ingest(data_num)
    except Exception as e:
        print(e)
    print(" Extracting 3 values ...")
    for i in range(3):
        extract = num.output()
        print(f" Numeric value {extract[0]}: {extract[1]}")
    print()

    text = TextProcessor()
    print("Testing Text Processor ...")
    print(f" Trying to validate input '{a}': {text.validate(a)}")
    data_txt = ['Hello', 'Nexus', 'World']
    print(f" Processing data: {data_txt}")
    try:
        text.ingest(data_txt)
    except Exception as e:
        print(f" {e}")
    print(" extacting 1 value ...")
    extract_text = text.output()
    print(f" Text value {extract_text[0]}: {extract_text[1]}")
    print()

    log = LogProcessor()
    print("Testing Log processor ...")
    print(f" Trying to validate input '{b}': {log.validate(b)}")
    data_log = [{'log_level': 'NOTICE', 'log_message': 'Connection to server'},
                {'log_level': 'ERROR', 'log_message': 'Unauthorized access!!'}]
    try:
        if log.validate(data_log):
            print(f" Processing data: {data_log}")
            log.ingest(data_log)
            print(" extacting 2 values ...")
            extract_log = log.output()
            print(f" log value {extract_log[0]}: {extract_log[1]}")
            extract_log = log.output()
            print(f" log value {extract_log[0]}: {extract_log[1]}")
    except Exception as e:
        print(f" {e}")
    print()
    

if __name__ == "__main__":
    main()
