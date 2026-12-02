package de.soderer.dbexport.writer;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import de.soderer.dbexport.DbExport;
import de.soderer.dbexport.writer.structure.DbStructureSqlWriter;
import de.soderer.dbexport.writer.structure.PostgreSqlStructureWriter;
import de.soderer.dbexport.writer.structure.SqlStructureWriter;
import de.soderer.utilities.DateUtilities;
import de.soderer.utilities.StringUtilities;
import de.soderer.utilities.db.data.DbVendor;

/**
 * Writer for SQL insert statements. The table name is taken from the FROM clause of the exported statement.
 *
 * <p>
 * The structure export writes SQL DDL statements (CREATE TABLE, CREATE INDEX, foreign keys) without data, for
 * PostgreSQL in the format of pg_dump (see {@link PostgreSqlStructureWriter}).
 * </p>
 */
public class SqlDataWriter implements DataWriter {
	/**
	 * Character encoding of the output.
	 */
	protected Charset encoding = StandardCharsets.UTF_8;

	private final DbVendor dbVendor;

	private Writer fileWriter = null;
	private String tableName = null;
	private String columnNamesPart = null;

	/**
	 * Creates the writer.
	 *
	 * @param dbVendor the vendor of the exported database, used for the structure export
	 */
	public SqlDataWriter(final DbVendor dbVendor) {
		this.dbVendor = dbVendor;
	}

	/**
	 * Sets the character encoding of the output. Default is UTF-8.
	 *
	 * @param encoding the character encoding (null is ignored)
	 */
	public void setEncoding(final Charset encoding) {
		if (encoding != null) {
			this.encoding = encoding;
		}
	}

	@Override
	public String getFileExtension() {
		return "sql";
	}

	@Override
	public String getConfigurationLogString() {
		return getTextConfigurationLogString();
	}

	/**
	 * Returns the configuration of the encoding and the locale for the export log.
	 *
	 * @return lines of "Key: value", each ending with a line break
	 */
	private String getTextConfigurationLogString() {
		return "Encoding: " + encoding + "\n";
	}

	@Override
	public void open(final OutputStream outputStream, final String sqlStatement, final List<DataColumn> columns) throws Exception {
		fileWriter = new BufferedWriter(new OutputStreamWriter(outputStream, encoding));

		// Each line of the statement as comment, so the lines of a multi line statement are not executed on import
		for (final String statementLine : sqlStatement.split("\r\n|\r|\n")) {
			fileWriter.write("--" + statementLine + "\n");
		}

		tableName = getTableNameOfStatement(sqlStatement);
		columnNamesPart = StringUtilities.join(DataColumn.getNames(columns), ", ");
	}

	/**
	 * Returns the table name of the FROM clause of a select statement.
	 *
	 * @param sqlStatement the select statement
	 * @return the first table name of the FROM clause, or "export_tbl" if there is none
	 */
	private static String getTableNameOfStatement(final String sqlStatement) {
		// FROM may also be surrounded by line breaks or tabs
		final Matcher fromMatcher = Pattern.compile("\\sFROM\\s+([^\\s,;()]+)", Pattern.CASE_INSENSITIVE).matcher(sqlStatement);
		if (fromMatcher.find()) {
			return fromMatcher.group(1);
		} else {
			return "export_tbl";
		}
	}

	@Override
	public void writeItem(final List<Object> values) throws Exception {
		final List<String> sqlValues = new ArrayList<>(values.size());
		for (final Object value : values) {
			if (value == null) {
				sqlValues.add("NULL");
			} else if (value instanceof String) {
				sqlValues.add("'" + ((String) value).replace("'", "''") + "'");
			} else if (value instanceof LocalDate) {
				sqlValues.add("'" + DateUtilities.formatDate(DateUtilities.ANSI_SQL_DATE_FORMAT, (LocalDate) value) + "'");
			} else if (value instanceof LocalDateTime) {
				sqlValues.add("'" + DateUtilities.formatDate(DateUtilities.ANSI_SQL_DATETIME_FORMAT, (LocalDateTime) value) + "'");
			} else if (value instanceof ZonedDateTime) {
				sqlValues.add("'" + DateUtilities.formatDate(DateUtilities.ANSI_SQL_DATETIME_FORMAT, (ZonedDateTime) value) + "'");
			} else if (value instanceof Date) {
				sqlValues.add("'" + DateUtilities.formatDate(DateUtilities.ANSI_SQL_DATETIME_FORMAT, (Date) value) + "'");
			} else if (value instanceof Number) {
				sqlValues.add(value.toString());
			} else if (value instanceof byte[]) {
				sqlValues.add("'" + Base64.getEncoder().encodeToString((byte[]) value) + "'");
			} else {
				sqlValues.add("'" + value.toString().replace("'", "''") + "'");
			}
		}
		fileWriter.write("INSERT INTO " + tableName + " (" + columnNamesPart + ") VALUES (" + StringUtilities.join(sqlValues, ", ") + ");\n");
	}

	@Override
	public void finish() throws Exception {
		fileWriter.flush();
	}

	@Override
	public void close() throws IOException {
		if (fileWriter != null) {
			try {
				fileWriter.close();
			} catch (final Exception e) {
				e.printStackTrace();
			}
			fileWriter = null;
		}
	}

	/**
	 * The structure is exported as SQL file.
	 *
	 * @return "sql"
	 */
	@Override
	public String getStructureFileExtension() {
		return "sql";
	}

	/**
	 * Writes the structure of the tables as SQL DDL statements without data (like "pg_dump --schema-only"): CREATE
	 * TABLE statements, then the indices and the foreign keys (see {@link DbStructureSqlWriter}).
	 */
	@Override
	public void writeDbStructure(final Connection connection, final List<String> tablesToExport, final OutputStream outputStream, final StructureProgressListener progressListener) throws Exception {
		// PostgreSQL: complete dump in the format of pg_dump, other vendors: tables, indices and foreign keys via JDBC metadata
		final SqlStructureWriter structureWriter = dbVendor == DbVendor.PostgreSQL
				? new PostgreSqlStructureWriter(connection, encoding)
				: new DbStructureSqlWriter(dbVendor, connection);
		try (Writer structureFileWriter = new BufferedWriter(new OutputStreamWriter(outputStream, encoding))) {
			structureWriter.writeStructure(tablesToExport, structureFileWriter, getCreatorText(), new SqlStructureWriter.ProgressListener() {
				@Override
				public void tableDone() {
					progressListener.tableDone();
				}

				@Override
				public boolean isCanceled() {
					return progressListener.isCanceled();
				}
			});
		}
	}

	/**
	 * Writes a CREATE TABLE statement for the result columns of a select statement. The table name is taken from the
	 * FROM clause, like for the data export.
	 */
	@Override
	public void writeStatementStructure(final Connection connection, final String sqlStatement, final OutputStream outputStream) throws Exception {
		final DbStructureSqlWriter structureWriter = new DbStructureSqlWriter(dbVendor, connection);
		try (Writer structureFileWriter = new BufferedWriter(new OutputStreamWriter(outputStream, encoding));
				Statement statement = connection.createStatement()) {
			// Only the metadata of the result is needed
			statement.setMaxRows(1);
			try (ResultSet resultSet = statement.executeQuery(sqlStatement)) {
				structureFileWriter.write(structureWriter.createHeader(getCreatorText()));
				for (final String statementLine : sqlStatement.split("\r\n|\r|\n")) {
					structureFileWriter.write("-- " + statementLine + "\n");
				}
				structureFileWriter.write(structureWriter.createTableStatementForResult(getTableNameOfStatement(sqlStatement), resultSet.getMetaData()));
			}
		}
	}

	private static String getCreatorText() {
		return DbExport.APPLICATION_NAME + " " + DbExport.VERSION;
	}
}
