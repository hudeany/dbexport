package de.soderer.dbexport.writer;

import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Column of an exported result with its database type, as given by the JDBC driver.
 */
public class DataColumn {
	private final String name;
	private final int jdbcType;
	private final String typeName;
	private final int precision;
	private final int scale;
	private final boolean nullable;
	private final boolean signed;
	private final String className;

	/**
	 * Creates a column.
	 *
	 * @param name the column name
	 * @param jdbcType the JDBC type (see {@link java.sql.Types})
	 * @param typeName the database specific type name, or null
	 * @param precision the precision (number of digits or characters), 0 if unknown
	 * @param scale the number of digits after the decimal point, 0 if unknown
	 * @param nullable false if the column is known to contain no nulls
	 * @param signed whether numbers are signed
	 * @param className the Java class of the values, or null
	 */
	public DataColumn(final String name, final int jdbcType, final String typeName, final int precision, final int scale, final boolean nullable, final boolean signed, final String className) {
		this.name = name;
		this.jdbcType = jdbcType;
		this.typeName = typeName;
		this.precision = precision;
		this.scale = scale;
		this.nullable = nullable;
		this.signed = signed;
		this.className = className;
	}

	/**
	 * Reads the columns of a result. Details which a driver does not support are set to defaults.
	 *
	 * @param metaData the metadata of the result
	 * @return the columns in result order
	 * @throws SQLException if the column names or types cannot be read
	 */
	public static List<DataColumn> fromMetaData(final ResultSetMetaData metaData) throws SQLException {
		final List<DataColumn> columns = new ArrayList<>();
		for (int i = 1; i <= metaData.getColumnCount(); i++) {
			String typeName = null;
			int precision = 0;
			int scale = 0;
			boolean nullable = true;
			boolean signed = true;
			String className = null;
			try {
				typeName = metaData.getColumnTypeName(i);
			} catch (@SuppressWarnings("unused") final SQLException | RuntimeException e) {
				// Not supported by the driver
			}
			try {
				precision = metaData.getPrecision(i);
				scale = metaData.getScale(i);
			} catch (@SuppressWarnings("unused") final SQLException | RuntimeException e) {
				// Not supported by the driver (e.g. for lob columns)
			}
			try {
				nullable = metaData.isNullable(i) != ResultSetMetaData.columnNoNulls;
			} catch (@SuppressWarnings("unused") final SQLException | RuntimeException e) {
				// Not supported by the driver
			}
			try {
				signed = metaData.isSigned(i);
			} catch (@SuppressWarnings("unused") final SQLException | RuntimeException e) {
				// Not supported by the driver
			}
			try {
				className = metaData.getColumnClassName(i);
			} catch (@SuppressWarnings("unused") final SQLException | RuntimeException e) {
				// Not supported by the driver
			}
			columns.add(new DataColumn(metaData.getColumnName(i), metaData.getColumnType(i), typeName, precision, scale, nullable, signed, className));
		}
		return columns;
	}

	/**
	 * Returns the column names of columns.
	 *
	 * @param columns the columns
	 * @return the column names in the same order
	 */
	public static List<String> getNames(final List<DataColumn> columns) {
		final List<String> names = new ArrayList<>();
		for (final DataColumn column : columns) {
			names.add(column.getName());
		}
		return names;
	}

	/**
	 * Returns the column name.
	 *
	 * @return the column name
	 */
	public String getName() {
		return name;
	}

	/**
	 * Returns the JDBC type.
	 *
	 * @return the JDBC type (see {@link java.sql.Types})
	 */
	public int getJdbcType() {
		return jdbcType;
	}

	/**
	 * Returns the database specific type name.
	 *
	 * @return the type name, or null
	 */
	public String getTypeName() {
		return typeName;
	}

	/**
	 * Returns the precision.
	 *
	 * @return the number of digits or characters, 0 if unknown
	 */
	public int getPrecision() {
		return precision;
	}

	/**
	 * Returns the scale.
	 *
	 * @return the number of digits after the decimal point, 0 if unknown (may be negative for some databases)
	 */
	public int getScale() {
		return scale;
	}

	/**
	 * Returns whether the column may contain null values.
	 *
	 * @return false if the column is known to contain no nulls
	 */
	public boolean isNullable() {
		return nullable;
	}

	/**
	 * Returns whether numbers of the column are signed.
	 *
	 * @return false for unsigned numbers (e.g. MySQL "INT UNSIGNED")
	 */
	public boolean isSigned() {
		return signed;
	}

	/**
	 * Returns the Java class of the values.
	 *
	 * @return the fully qualified class name, or null if unknown
	 */
	public String getClassName() {
		return className;
	}

	@Override
	public String toString() {
		return name + " " + typeName + "(" + jdbcType + ")";
	}
}
