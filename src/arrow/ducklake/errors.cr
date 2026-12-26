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

    # :nodoc:
    #
    # Other clients kept the catalog database busy for as long as this one waits for them.
    class BusyError < ConflictError
    end

    # Raised when attempting to create a schema or table that already exists.
    class AlreadyExistsError < ConflictError
      include Arrow::Dataset::AlreadyExistsError
    end

    # Raised when the connection to the catalog database failed during a commit, so that it is
    # unknown whether the commit happened. The newest snapshot of the catalog tells.
    class CommitUnknownError < DuckLakeError
    end

    # Raised when the object store or a disk failed, for example because it is full, or the
    # network. The cause is the error of the store.
    class StorageError < DuckLakeError
    end

    # :nodoc:
    #
    # Turns the errors of object stores and files into `Arrow::Error`s. `what` was about to happen.
    def self.storing(what : String, & : -> T) : T forall T
      yield
    rescue ex : ::ObjectStore::NotFoundError | ::File::NotFoundError
      raise NotFoundError.new("DuckLake cannot #{what}: #{ex.message}", cause: ex)
    rescue ex : ::ObjectStore::Error | IO::Error
      raise StorageError.new("DuckLake cannot #{what}: #{ex.message}", cause: ex)
    end
  end
end
