package de.soderer.dbexport.writer;

import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.sql.Connection;
import java.util.List;

/**
 * Writer of one export format.
 *
 * <p>
 * The export worker reads the data from the database and hands it over item by item. A writer is used for one output
 * at a time: {@link #open(OutputStream, String, List)}, then {@link #writeItem(List)} for each data item, then
 * {@link #finish()}. {@link #close()} is always called at the end, also after errors, and may be called several times.
 * For an export of several tables, the writer is opened again for each table.
 * </p>
 *
 * <p>
 * The values of a data item are typed: null, String, Boolean, Number (Integer, Long, BigDecimal, Double, ...),
 * LocalDate (DATE columns), LocalDateTime or ZonedDateTime (date time columns, already converted into the export time
 * zone), byte[] (binary data, only if {@link #isBinaryValueSupported()}, otherwise binary data is Base64 encoded by the
 * worker) or any other object of the JDBC driver. The names of lob files (see "createBlobFiles") are given as String.
 * </p>
 */
public interface DataWriter extends Closeable {
	/**
	 * Listener for the progress of a structure export.
	 */
	interface StructureProgressListener {
		/**
		 * Signals that the structure of one more table was written.
		 */
		void tableDone();

		/**
		 * Returns whether the export was canceled.
		 *
		 * @return true if the export should stop
		 */
		boolean isCanceled();
	}

	/**
	 * Returns the file extension of the export format.
	 *
	 * @return the file extension without dot, e.g. "csv"
	 */
	String getFileExtension();

	/**
	 * Returns the format specific configuration for the export log.
	 *
	 * @return lines of "Key: value", each ending with a line break
	 */
	String getConfigurationLogString();

	/**
	 * Returns whether the format is binary, so it cannot be written to the console or the GUI.
	 *
	 * @return true for binary formats
	 */
	default boolean isBinaryFormat() {
		return false;
	}

	/**
	 * Returns whether binary data is given as byte[]. Otherwise binary data is given Base64 encoded as String.
	 *
	 * @return true if the format stores binary data natively
	 */
	default boolean isBinaryValueSupported() {
		return false;
	}

	/**
	 * Starts a new output.
	 *
	 * @param outputStream the output, closed by {@link #close()}
	 * @param sqlStatement the exported select statement
	 * @param columns the columns of the result, with their database types
	 * @throws Exception if the output cannot be written or the columns cannot be written in this format
	 */
	void open(OutputStream outputStream, String sqlStatement, List<DataColumn> columns) throws Exception;

	/**
	 * Writes a data item.
	 *
	 * @param values the values in column order (see the description of this interface for the types)
	 * @throws Exception if the item cannot be written
	 */
	void writeItem(List<Object> values) throws Exception;

	/**
	 * Finishes the output after the last data item, e.g. writes closing tags or the file footer.
	 *
	 * @throws Exception if the output cannot be written
	 */
	void finish() throws Exception;

	/**
	 * Closes the output stream and releases all resources. Must be callable several times and after errors.
	 *
	 * @throws IOException if closing fails
	 */
	@Override
	void close() throws IOException;

	/**
	 * Returns the file extension of a structure export in the format of this writer.
	 *
	 * @return the file extension without dot, or null if the structure is exported as JSON (default)
	 */
	default String getStructureFileExtension() {
		return null;
	}

	/**
	 * Writes the structure of tables in the format of this writer. Only called if
	 * {@link #getStructureFileExtension()} is not null.
	 *
	 * @param connection the database connection
	 * @param tablesToExport the names of the tables
	 * @param outputStream the output, to be closed after writing
	 * @param progressListener listener for the progress
	 * @throws Exception if the structure cannot be read or written
	 */
	default void writeDbStructure(final Connection connection, final List<String> tablesToExport, final OutputStream outputStream, final StructureProgressListener progressListener) throws Exception {
		throw new UnsupportedOperationException("Structure export is not supported by " + getClass().getSimpleName());
	}

	/**
	 * Writes the structure of the result columns of a select statement in the format of this writer. Only called if
	 * {@link #getStructureFileExtension()} is not null.
	 *
	 * @param connection the database connection
	 * @param sqlStatement the select statement
	 * @param outputStream the output, to be closed after writing
	 * @throws Exception if the structure cannot be read or written
	 */
	default void writeStatementStructure(final Connection connection, final String sqlStatement, final OutputStream outputStream) throws Exception {
		throw new UnsupportedOperationException("Structure export is not supported by " + getClass().getSimpleName());
	}
}
