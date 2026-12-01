package de.soderer.dbexport.writer;

import java.io.IOException;
import java.io.OutputStream;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.Date;
import java.util.List;

import de.soderer.utilities.DateUtilities;
import de.soderer.yaml.YamlWriter;
import de.soderer.yaml.data.YamlMapping;

/**
 * Writer for YAML data (a sequence of mappings).
 */
public class YamlDataWriter extends AbstractTextDataWriter {
	private YamlWriter yamlWriter = null;
	private List<String> columnNames = null;

	/**
	 * Creates the writer with ISO 8601 date formats.
	 */
	public YamlDataWriter() {
		dateFormatPattern = DateUtilities.ISO_8601_DATE_FORMAT_NO_TIMEZONE;
		dateTimeFormatPattern = DateUtilities.ISO_8601_DATETIME_FORMAT_NO_TIMEZONE;
	}

	@Override
	public String getFileExtension() {
		return "yaml";
	}

	@Override
	public String getConfigurationLogString() {
		return getTextConfigurationLogString();
	}

	@Override
	public void open(final OutputStream outputStream, final String sqlStatement, final List<DataColumn> columns) throws Exception {
		yamlWriter = new YamlWriter(outputStream, encoding);
		columnNames = DataColumn.getNames(columns);
	}

	@Override
	public void writeItem(final List<Object> values) throws Exception {
		final YamlMapping yamlMapping = new YamlMapping();
		for (int i = 0; i < values.size(); i++) {
			final String columnName = columnNames.get(i);
			final Object value = values.get(i);
			if (value == null) {
				yamlMapping.add(columnName, null);
			} else if (value instanceof LocalDate) {
				yamlMapping.add(columnName, getDateFormatter().format((LocalDate) value));
			} else if (value instanceof LocalDateTime) {
				yamlMapping.add(columnName, getDateTimeFormatter().format((LocalDateTime) value));
			} else if (value instanceof ZonedDateTime) {
				yamlMapping.add(columnName, getDateTimeFormatter().format((ZonedDateTime) value));
			} else if (value instanceof Boolean || value instanceof Date || value instanceof Number || value instanceof String) {
				yamlMapping.add(columnName, value);
			} else if (value instanceof byte[]) {
				yamlMapping.add(columnName, encodeBinary((byte[]) value));
			} else {
				throw new Exception("Unexpected data type: " + value.getClass().getSimpleName());
			}
		}
		if (!values.isEmpty()) {
			yamlWriter.addSequenceItem(yamlMapping);
		}
	}

	@Override
	public void finish() throws Exception {
		// Nothing to do, each item is written completely
	}

	@Override
	public void close() throws IOException {
		if (yamlWriter != null) {
			try {
				yamlWriter.close();
			} catch (final Exception e) {
				e.printStackTrace();
			}
			yamlWriter = null;
		}
	}
}
