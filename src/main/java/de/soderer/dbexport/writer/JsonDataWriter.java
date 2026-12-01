package de.soderer.dbexport.writer;

import java.io.IOException;
import java.io.OutputStream;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.Date;
import java.util.List;

import de.soderer.json.JsonWriter;
import de.soderer.utilities.DateUtilities;

/**
 * Writer for JSON data (an array of objects).
 */
public class JsonDataWriter extends AbstractTextDataWriter {
	private JsonWriter jsonWriter = null;
	private List<String> columnNames = null;

	private String indentation = "\t";
	private boolean beautify = false;

	/**
	 * Creates the writer with ISO 8601 date formats.
	 */
	public JsonDataWriter() {
		dateFormatPattern = DateUtilities.ISO_8601_DATE_FORMAT_NO_TIMEZONE;
		dateTimeFormatPattern = DateUtilities.ISO_8601_DATETIME_FORMAT_NO_TIMEZONE;
	}

	/**
	 * Sets the indentation of beautified output. Default is a tab.
	 *
	 * @param indentation the indentation string
	 */
	public void setIndentation(final String indentation) {
		this.indentation = indentation;
	}

	/**
	 * Sets whether the output is indented (default: false).
	 *
	 * @param beautify true if the output is indented
	 */
	public void setBeautify(final boolean beautify) {
		this.beautify = beautify;
	}

	@Override
	public String getFileExtension() {
		return "json";
	}

	@Override
	public String getConfigurationLogString() {
		return getTextConfigurationLogString()
				+ "Beautify: " + beautify + "\n"
				+ "Indentation: \"" + indentation + "\"\n";
	}

	@Override
	public void open(final OutputStream outputStream, final String sqlStatement, final List<DataColumn> columns) throws Exception {
		jsonWriter = new JsonWriter(outputStream, encoding);
		jsonWriter.setIndentation(indentation);
		jsonWriter.setUglify(!beautify);
		columnNames = DataColumn.getNames(columns);
		jsonWriter.openJsonArray();
	}

	@Override
	public void writeItem(final List<Object> values) throws Exception {
		jsonWriter.openJsonObject();
		for (int i = 0; i < values.size(); i++) {
			final Object value = values.get(i);
			jsonWriter.openJsonObjectProperty(columnNames.get(i));
			if (value == null) {
				jsonWriter.addSimpleJsonObjectPropertyValueNull();
			} else if (value instanceof Boolean) {
				jsonWriter.addSimpleJsonObjectPropertyValue((Boolean) value);
			} else if (value instanceof Date) {
				jsonWriter.addSimpleJsonObjectPropertyValue((Date) value);
			} else if (value instanceof LocalDate) {
				jsonWriter.addSimpleJsonObjectPropertyValue((LocalDate) value);
			} else if (value instanceof LocalDateTime) {
				jsonWriter.addSimpleJsonObjectPropertyValue((LocalDateTime) value);
			} else if (value instanceof Number) {
				jsonWriter.addSimpleJsonObjectPropertyValue((Number) value);
			} else if (value instanceof String) {
				jsonWriter.addSimpleJsonObjectPropertyValue((String) value);
			} else if (value instanceof ZonedDateTime) {
				jsonWriter.addSimpleJsonObjectPropertyValue((ZonedDateTime) value);
			} else if (value instanceof byte[]) {
				jsonWriter.addSimpleJsonObjectPropertyValue(encodeBinary((byte[]) value));
			} else {
				throw new Exception("Unexpected data type: " + value.getClass().getSimpleName());
			}
		}
		jsonWriter.closeJsonObject();
	}

	@Override
	public void finish() throws Exception {
		jsonWriter.closeJsonArray();
	}

	@Override
	public void close() throws IOException {
		if (jsonWriter != null) {
			try {
				jsonWriter.close();
			} catch (final Exception e) {
				e.printStackTrace();
			}
			jsonWriter = null;
		}
	}
}
