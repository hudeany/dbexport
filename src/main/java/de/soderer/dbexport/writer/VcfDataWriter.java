package de.soderer.dbexport.writer;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import de.soderer.utilities.vcf.VcfCard;
import de.soderer.utilities.vcf.VcfWriter;

/**
 * Writer for vCard data (VCF). The column names select the vCard properties.
 */
public class VcfDataWriter implements DataWriter {
	/**
	 * Character encoding of the output.
	 */
	protected Charset encoding = StandardCharsets.UTF_8;

	private VcfWriter vcfWriter = null;
	private List<String> columnNames = null;

	/**
	 * Creates the writer with the default settings.
	 */
	public VcfDataWriter() {
		// Nothing to initialize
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
		return "vcf";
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
		vcfWriter = new VcfWriter(outputStream, encoding);
		columnNames = DataColumn.getNames(columns);
	}

	@Override
	public void writeItem(final List<Object> values) throws Exception {
		final Map<String, Object> vcfCardMap = new HashMap<>();
		for (int i = 0; i < values.size(); i++) {
			vcfCardMap.put(columnNames.get(i), values.get(i));
		}
		vcfWriter.writeCard(VcfCard.fromMap(vcfCardMap));
	}

	@Override
	public void finish() throws Exception {
		// Nothing to do, each card is written completely
	}

	@Override
	public void close() throws IOException {
		if (vcfWriter != null) {
			try {
				vcfWriter.close();
			} catch (final Exception e) {
				e.printStackTrace();
			}
			vcfWriter = null;
		}
	}
}
