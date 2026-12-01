package de.soderer.dbexport.writer;

import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import de.soderer.dbexport.DbExport;
import de.soderer.parquet.ParquetColumn;
import de.soderer.parquet.ParquetCompression;
import de.soderer.parquet.ParquetDataException;
import de.soderer.parquet.ParquetFormat;
import de.soderer.parquet.ParquetSchema;
import de.soderer.parquet.ParquetType;
import de.soderer.parquet.ParquetWriter;

/**
 * Writer for Apache Parquet files. Each data item becomes a row, the column types are derived from the JDBC types of
 * the result columns.
 *
 * <p>
 * Type mapping:
 * </p>
 * <ul>
 * <li>BIT, BOOLEAN: BOOLEAN</li>
 * <li>TINYINT, SMALLINT, INTEGER: INT32 (unsigned INTEGER: INT64)</li>
 * <li>BIGINT: INT64 (unsigned BIGINT: DECIMAL(20,0))</li>
 * <li>REAL: FLOAT; FLOAT, DOUBLE: DOUBLE</li>
 * <li>NUMERIC, DECIMAL: DECIMAL(precision, scale), or STRING if the database reports no usable precision (e.g. Oracle
 * NUMBER without precision)</li>
 * <li>DATE: DATE; TIME: TIME_MICROS; TIMESTAMP (with or without time zone): TIMESTAMP_MICROS in the export time
 * zone</li>
 * <li>BINARY, VARBINARY, LONGVARBINARY, BLOB: BINARY (STRING with the lob file names, if blob files are created)</li>
 * <li>Columns of class java.util.UUID: UUID</li>
 * <li>All other types (CHAR, VARCHAR, CLOB, XML, JSON, ...): STRING</li>
 * </ul>
 *
 * <p>
 * All columns are written as optional (nullable), because many JDBC drivers report the nullability of computed or
 * joined columns incorrectly. Duplicate column names of the result get a numeric suffix ("_2", "_3", ...), because
 * Parquet requires unique column names.
 * </p>
 */
public class ParquetDataWriter implements DataWriter {
	/** Default compression of the Parquet pages */
	public static final ParquetCompression DEFAULT_COMPRESSION = ParquetCompression.ZSTD;

	/** Maximum precision of a decimal column, larger precisions are written as STRING */
	private static final int MAX_DECIMAL_PRECISION = 38;

	private ParquetCompression compression = DEFAULT_COMPRESSION;
	private boolean createBlobFiles = false;

	private ParquetWriter parquetWriter = null;
	private ParquetSchema schema = null;
	private List<ParquetType> columnTypes = null;
	private OutputStream outputStream = null;

	/**
	 * Creates the writer with the default settings.
	 */
	public ParquetDataWriter() {
		// Nothing to initialize
	}

	/**
	 * Sets the compression of the Parquet pages (default: ZSTD).
	 *
	 * @param compression the compression, null for the default
	 */
	public void setCompression(final ParquetCompression compression) {
		this.compression = compression == null ? DEFAULT_COMPRESSION : compression;
	}

	/**
	 * Sets whether blobs are exported as separate files. Then the blob columns contain the file names and are written
	 * as STRING columns.
	 *
	 * @param createBlobFiles true if blobs are exported as separate files
	 */
	public void setCreateBlobFiles(final boolean createBlobFiles) {
		this.createBlobFiles = createBlobFiles;
	}

	@Override
	public String getFileExtension() {
		return "parquet";
	}

	@Override
	public boolean isBinaryFormat() {
		return true;
	}

	@Override
	public boolean isBinaryValueSupported() {
		return true;
	}

	@Override
	public String getConfigurationLogString() {
		return "ParquetCompression: " + compression + "\n";
	}

	@Override
	public void open(final OutputStream outputStreamToUse, final String sqlStatement, final List<DataColumn> columns) throws Exception {
		outputStream = outputStreamToUse;
		schema = new ParquetSchema();
		columnTypes = new ArrayList<>();
		final Set<String> usedColumnNames = new HashSet<>();
		for (final DataColumn column : columns) {
			final ParquetType type = getParquetType(column);
			schema.addColumn(new ParquetColumn(getUniqueColumnName(column.getName(), usedColumnNames), type, true));
			columnTypes.add(type);
		}

		final ParquetFormat format = new ParquetFormat()
				.withCompression(compression)
				.withCreatedBy(DbExport.APPLICATION_NAME + " " + DbExport.VERSION);
		if (sqlStatement != null) {
			format.setKeyValueMetadata("dbexport.sqlStatement", sqlStatement);
		}
		parquetWriter = new ParquetWriter(outputStream, schema, format);
	}

	/**
	 * Returns a unique column name, because Parquet does not allow duplicate column names, which may occur in the
	 * result of a join. Column names are compared case insensitive, because many readers (e.g. DuckDB, Spark) do so.
	 */
	private static String getUniqueColumnName(final String columnName, final Set<String> usedColumnNames) {
		final String baseName = columnName == null || columnName.isEmpty() ? "column" : columnName;
		String uniqueName = baseName;
		int suffix = 2;
		while (!usedColumnNames.add(uniqueName.toLowerCase(Locale.ROOT))) {
			uniqueName = baseName + "_" + suffix++;
		}
		return uniqueName;
	}

	/**
	 * Returns the Parquet type for the JDBC type of a result column.
	 *
	 * @param column the result column
	 * @return the Parquet type
	 */
	ParquetType getParquetType(final DataColumn column) {
		if ("java.util.UUID".equals(column.getClassName())) {
			return ParquetType.UUID;
		}

		switch (column.getJdbcType()) {
			case Types.BIT:
			case Types.BOOLEAN:
				return ParquetType.BOOLEAN;
			case Types.TINYINT:
			case Types.SMALLINT:
				return ParquetType.INT32;
			case Types.INTEGER:
				return column.isSigned() ? ParquetType.INT32 : ParquetType.INT64;
			case Types.BIGINT:
				return column.isSigned() ? ParquetType.INT64 : ParquetType.decimal(20, 0);
			case Types.REAL:
				return ParquetType.FLOAT;
			case Types.FLOAT:
			case Types.DOUBLE:
				return ParquetType.DOUBLE;
			case Types.NUMERIC:
			case Types.DECIMAL:
				if (column.getPrecision() > 0 && column.getPrecision() <= MAX_DECIMAL_PRECISION && column.getScale() >= 0 && column.getScale() <= column.getPrecision()) {
					return ParquetType.decimal(column.getPrecision(), column.getScale());
				} else {
					return ParquetType.STRING;
				}
			case Types.DATE:
				return ParquetType.DATE;
			case Types.TIME:
				return ParquetType.TIME_MICROS;
			case Types.TIMESTAMP:
			case Types.TIMESTAMP_WITH_TIMEZONE:
				// The worker already converted the values into the export time zone
				return ParquetType.TIMESTAMP_MICROS;
			case Types.BINARY:
			case Types.VARBINARY:
			case Types.LONGVARBINARY:
			case Types.BLOB:
				return createBlobFiles ? ParquetType.STRING : ParquetType.BINARY;
			default:
				return ParquetType.STRING;
		}
	}

	@Override
	public void writeItem(final List<Object> values) throws Exception {
		final List<Object> parquetValues = new ArrayList<>(values.size());
		for (int i = 0; i < values.size(); i++) {
			parquetValues.add(prepareValue(columnTypes.get(i), values.get(i)));
		}
		try {
			parquetWriter.writeValues(parquetValues);
		} catch (final ParquetDataException e) {
			throw new Exception("Cannot write Parquet row " + (parquetWriter.getWrittenRows() + 1) + ": " + e.getMessage(), e);
		}
	}

	/**
	 * Adjusts values, which the Parquet writer does not accept for the column type.
	 */
	private static Object prepareValue(final ParquetType type, final Object value) {
		if (value == null || type.getKind() != ParquetType.Kind.STRING) {
			return value;
		} else if (value instanceof byte[]) {
			// Binary data in a STRING column (e.g. lob file names were configured, but the driver delivers this column directly)
			return Base64.getEncoder().encodeToString((byte[]) value);
		} else if (value instanceof BigDecimal) {
			// Avoid the exponential notation of BigDecimal.toString()
			return ((BigDecimal) value).toPlainString();
		} else {
			return value;
		}
	}

	@Override
	public void finish() throws Exception {
		if (parquetWriter != null) {
			// Writes the footer and closes the output stream
			final ParquetWriter writerToClose = parquetWriter;
			parquetWriter = null;
			outputStream = null;
			writerToClose.close();
		}
	}

	@Override
	public void close() throws IOException {
		// After an error no footer is written, the incomplete output file is removed by the worker
		parquetWriter = null;
		if (outputStream != null) {
			final OutputStream streamToClose = outputStream;
			outputStream = null;
			streamToClose.close();
		}
	}
}
