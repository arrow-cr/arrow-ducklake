module Arrow
  module DuckLake
    # Base exception raised by DuckLake catalog and table operations.
    #
    # ```
    # begin
    #   catalog.table("analytics", "missing_table")
    # rescue ex : Arrow::DuckLake::NotFoundError
    #   puts "Missing object: #{ex.message}"
    # rescue ex : Arrow::DuckLake::DuckLakeError
    #   puts "DuckLake error: #{ex.message}"
    # end
    # ```
    class DuckLakeError < Arrow::Error
    end

    # Raised when a requested DuckLake schema, table, snapshot, column, or file does not exist.
    class NotFoundError < DuckLakeError
      include Arrow::Dataset::NotFoundError
    end

    # Raised when a DuckLake transaction or state precondition fails.
    class ConflictError < DuckLakeError
      include Arrow::Dataset::ConflictError
    end

    # Raised when attempting to create a schema or table that already exists.
    class AlreadyExistsError < ConflictError
      include Arrow::Dataset::AlreadyExistsError
    end
  end
end
