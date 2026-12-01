package de.soderer.dbexport.writer;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;

import de.soderer.csv.CsvFormat;
import de.soderer.csv.CsvFormat.QuoteMode;
import de.soderer.csv.CsvReader;
import de.soderer.csv.CsvWriter;
import de.soderer.utilities.DateUtilities;
import de.soderer.utilities.Utilities;

/**
 * Writer for CSV data.
 *
 * <p>
 * With "beautify" the columns are aligned: the data is written into a temporary file first, then the final output is
 * written with the column widths found.
 * </p>
 */
public class CsvDataWriter extends AbstractTextDataWriter {
	private char separator = ';';
	private char stringQuote = '"';
	private char stringQuoteEscapeCharacter = '"';
	private boolean interpretEscapeSequences = true;
	private String nullValueText = "";
	private boolean alwaysQuote = false;
	private boolean noHeaders = false;
	private boolean beautify = false;

	private CsvWriter csvWriter = null;
	private CsvWriter beautifiedCsvWriter = null;
	private File temporaryUglifiedFile = null;
	private boolean[] columnPaddings = null;
	private int[] minimumColumnSizes = null;

	/**
	 * Creates the writer with the default settings.
	 */
	public CsvDataWriter() {
		// Nothing to initialize
	}

	/**
	 * Sets the value separator. Default is ';'.
	 *
	 * @param separator the value separator
	 */
	public void setSeparator(final char separator) {
		this.separator = separator;
	}

	/**
	 * Sets the string quote character. Default is '"'.
	 *
	 * @param stringQuote the string quote character
	 */
	public void setStringQuote(final char stringQuote) {
		this.stringQuote = stringQuote;
	}

	/**
	 * Sets the character to escape the string quote within quoted values. Default is '"'.
	 *
	 * @param stringQuoteEscapeCharacter the escape character
	 */
	public void setStringQuoteEscapeCharacter(final char stringQuoteEscapeCharacter) {
		this.stringQuoteEscapeCharacter = stringQuoteEscapeCharacter;
	}

	/**
	 * Sets whether line breaks and tabs in string values are written as escape sequences like \n or \t (default: true).
	 *
	 * @param interpretEscapeSequences true if line breaks and tabs in string values are written as escape sequences like \n or \t
	 */
	public void setInterpretEscapeSequences(final boolean interpretEscapeSequences) {
		this.interpretEscapeSequences = interpretEscapeSequences;
	}

	/**
	 * Sets whether all values are quoted (default: false).
	 *
	 * @param alwaysQuote true if all values are quoted
	 */
	public void setAlwaysQuote(final boolean alwaysQuote) {
		this.alwaysQuote = alwaysQuote;
	}

	/**
	 * Sets whether the header line with the column names is omitted (default: false).
	 *
	 * @param noHeaders true if the header line with the column names is omitted
	 */
	public void setNoHeaders(final boolean noHeaders) {
		this.noHeaders = noHeaders;
	}

	/**
	 * Sets the text for null values. Default is an empty text.
	 *
	 * @param nullValueText the text for null values
	 */
	public void setNullValueText(final String nullValueText) {
		this.nullValueText = nullValueText;
	}

	/**
	 * Sets whether the columns are aligned (default: false).
	 *
	 * @param beautify true if the columns are aligned
	 */
	public void setBeautify(final boolean beautify) {
		this.beautify = beautify;
	}

	@Override
	public String getFileExtension() {
		return "csv";
	}

	@Override
	public String getConfigurationLogString() {
		return "Separator: " + separator + "\n"
				+ getTextConfigurationLogString()
				+ "StringQuote: " + stringQuote + "\n"
				+ "StringQuoteEscapeCharacter: " + stringQuoteEscapeCharacter + "\n"
				+ "InterpretEscapeSequences: " + interpretEscapeSequences + "\n"
				+ "AlwaysQuote: " + alwaysQuote + "\n"
				+ "Beautify: " + beautify + "\n";
	}

	private CsvFormat createCsvFormat() {
		return new CsvFormat()
				.withSeparator(separator)
				.withStringQuote(stringQuote)
				.withStringQuoteEscapeCharacter(stringQuoteEscapeCharacter)
				.withEscapeLineBreaks(interpretEscapeSequences)
				.withQuoteMode(alwaysQuote ? QuoteMode.QUOTE_ALL_DATA : QuoteMode.QUOTE_IF_NEEDED);
	}

	@Override
	public void open(final OutputStream outputStream, final String sqlStatement, final List<DataColumn> columns) throws Exception {
		if (beautify) {
			temporaryUglifiedFile = File.createTempFile("DbExport_Uglified", ".csv", new File(System.getProperty("java.io.tmpdir")));
			csvWriter = new CsvWriter(new FileOutputStream(temporaryUglifiedFile), encoding, createCsvFormat());
			// Same format as the temporary file, so the values are read back unchanged
			beautifiedCsvWriter = new CsvWriter(outputStream, encoding, createCsvFormat());
		} else {
			csvWriter = new CsvWriter(outputStream, encoding, createCsvFormat());
		}

		final List<String> columnNames = DataColumn.getNames(columns);
		if (!noHeaders) {
			csvWriter.writeValues(columnNames);
		}

		minimumColumnSizes = new int[columnNames.size()];
		for (int i = 0; i < columnNames.size(); i++) {
			minimumColumnSizes[i] = csvWriter.calculateOutputSizesOfValue(columnNames.get(i));
		}

		// Numbers are right aligned, all other values left aligned
		columnPaddings = new boolean[columnNames.size()];
		Arrays.fill(columnPaddings, true);
	}

	@Override
	public void writeItem(final List<Object> values) throws Exception {
		final List<String> textValues = new ArrayList<>(values.size());
		for (final Object value : values) {
			if (value == null) {
				textValues.add(nullValueText);
			} else if (value instanceof String) {
				textValues.add((String) value);
			} else if (value instanceof LocalDate) {
				textValues.add(getDateFormatter().format((LocalDate) value));
			} else if (value instanceof LocalDateTime) {
				textValues.add(getDateTimeFormatter().format((LocalDateTime) value));
			} else if (value instanceof ZonedDateTime) {
				textValues.add(getDateTimeFormatter().format((ZonedDateTime) value));
			} else if (value instanceof Date) {
				textValues.add(getDateFormatter().format(DateUtilities.getLocalDateTimeForDate((Date) value)));
			} else if (value instanceof Number) {
				columnPaddings[textValues.size()] = false;
				textValues.add(formatNumber((Number) value));
			} else if (value instanceof byte[]) {
				textValues.add(encodeBinary((byte[]) value));
			} else {
				textValues.add(value.toString());
			}

			final int index = textValues.size() - 1;
			minimumColumnSizes[index] = Math.max(minimumColumnSizes[index], csvWriter.calculateOutputSizesOfValue(textValues.get(index)));
		}
		csvWriter.writeValues(textValues);
	}

	@Override
	public void finish() throws Exception {
		csvWriter.flush();
		csvWriter.close();
		csvWriter = null;

		// Beautify data from the uglified temporary file
		if (beautifiedCsvWriter != null) {
			beautifiedCsvWriter.setColumnPaddings(columnPaddings);
			beautifiedCsvWriter.setMinimumColumnSizes(minimumColumnSizes);
			try (CsvReader csvReaderFinal = new CsvReader(new FileInputStream(temporaryUglifiedFile), encoding, new CsvFormat().withSeparator(separator).withStringQuote(stringQuote).withStringQuoteEscapeCharacter(stringQuoteEscapeCharacter).withEscapeLineBreaks(interpretEscapeSequences))) {
				List<String> nextLine;
				while ((nextLine = csvReaderFinal.readNextCsvLine()) != null) {
					beautifiedCsvWriter.writeValues(nextLine);
				}
			}
			beautifiedCsvWriter.close();
			beautifiedCsvWriter = null;
		}
	}

	@Override
	public void close() throws IOException {
		Utilities.closeQuietly(csvWriter);
		csvWriter = null;
		Utilities.closeQuietly(beautifiedCsvWriter);
		beautifiedCsvWriter = null;
		if (temporaryUglifiedFile != null) {
			temporaryUglifiedFile.delete();
			temporaryUglifiedFile = null;
		}
	}
}
