module Arrow
  module DuckLake
    # Base exception raised by DuckLake catalog and table operations.
    class DuckLakeError < Arrow::Error
    end

    # Raised when a requested DuckLake schema, table, snapshot, column, or file does not exist.
    class NotFoundError < DuckLakeError
    end

    # Raised when a DuckLake transaction or state precondition fails.
    class ConflictError < DuckLakeError
    end

    # Raised when attempting to create a schema or table that already exists.
    class AlreadyExistsError < ConflictError
    end
  end
end
