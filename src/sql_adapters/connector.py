from abc import ABC, abstractmethod
from types import TracebackType
from typing import (
    Any,
    Iterator,
    Mapping,
    NamedTuple,
    Optional,
    Self,
    Sequence,
    Type,
    TypeVar,
)

from sqlalchemy import CursorResult, Executable
from sqlalchemy.engine import Connection
from sqlalchemy.engine.interfaces import (
    CoreExecuteOptionsParameter,
)

from .utils import param_check

# This is just a redefinition of the sqlalchemy type  _CoreAnyExecuteParams
AnyExecuteParams = Mapping[str, Any] | Sequence[Mapping[str, Any]]
T = TypeVar("T", bound=NamedTuple)


class Connector(ABC):
    """
    An abstract base class for SQL database connectors.
    """

    @property
    @abstractmethod
    def connection(self) -> Connection:
        """
        Get the connection to database.
        """
        pass

    def execute(
        self,
        statement: Executable,
        parameters: AnyExecuteParams | None = None,
        execution_options: Mapping[str, Any]
        | CoreExecuteOptionsParameter
        | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> CursorResult[Any]:
        """
        Execute a SQL statement.  

        :param statement: The SQL statement to execute.  
        :param parameters: Optional parameters for the SQL statement.  
        :param execution_options: Optional execution options for the SQL statement.  
        :param args: Additional positional arguments passed to connection.execute().
        :param kwargs: Additional keyword arguments passed to connection.execute().

        :return: The result of the SQL statement execution.  
        """  # fmt: skip
        result = self.connection.execute(
            statement,
            parameters=parameters,
            execution_options=execution_options,
            *args,
            **kwargs,
        )
        return result

    def read_values(
        self, result: CursorResult[Any], result_type: type[T]
    ) -> Iterator[T]:
        """
        Translate result rows into NamedTuple of given type.

        :param result: Cursor result from running execute on a SQL query
        :param result_type: The type of NamedTuple to marshal rows into
        :return: Iterator of result_type instances
        """
        param_check(result, result_type)

        for row in result:
            yield result_type(*row)  # type: ignore[arg-type]

    def result_of(
        self,
        result_type: type[T],
        statement: Executable,
        parameters: AnyExecuteParams | None = None,
        execution_options: Mapping[str, Any]
        | CoreExecuteOptionsParameter
        | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> Iterator[T]:
        """
        Execute a statement and yield results as NamedTuple of given type.

        :param result_type: The NamedTuple type to marshal results to
        :param statement: The SQL statement to execute
        :param parameters: Optional parameters for the SQL statement.
        :param execution_options: Optional execution options for the SQL statement.
        :param args: Additional positional arguments passed to connection.execute().
        :param kwargs: Additional keyword arguments passed to connection.execute().
        :return: Result values in an iterator
        :rtype: Iterator[T]
        """
        result = self.execute(
            statement,
            parameters=parameters,
            execution_options=execution_options,
            *args,
            **kwargs,
        )
        return self.read_values(result, result_type)

    @abstractmethod
    def __enter__(self) -> Self:
        """Establish a connection to the database and start transaction"""
        return self

    @abstractmethod
    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[TracebackType],
    ) -> None:
        """
        Close the connection to the database,
        committing or rolling back transaction
        """
        pass
