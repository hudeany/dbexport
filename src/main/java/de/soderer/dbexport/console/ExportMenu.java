package de.soderer.dbexport.console;

import java.io.File;
import java.nio.charset.Charset;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import de.soderer.console.ConsoleMenu;
import de.soderer.console.ConsoleUtilities;
import de.soderer.console.ConsoleUtilities.TextColor;
import de.soderer.console.PasswordConsoleInput;
import de.soderer.console.SimpleConsoleInput;
import de.soderer.dbexport.DbExport;
import de.soderer.dbexport.DbExportDefinition;
import de.soderer.dbexport.DbExportDefinition.DataType;
import de.soderer.parquet.ParquetCompression;
import de.soderer.utilities.DateUtilities;
import de.soderer.utilities.FileCompressionType;
import de.soderer.utilities.FileUtilities;
import de.soderer.utilities.StringUtilities;
import de.soderer.utilities.Utilities;
import de.soderer.utilities.db.data.DbVendor;

/**
 * Console menu to configure and start a data export.
 */
public class ExportMenu extends ConsoleMenu {
	private DbExportDefinition dbExportDefinition = new DbExportDefinition();

	/**
	 * Returns the export definition edited by this menu.
	 *
	 * @return the export definition
	 */
	public DbExportDefinition getDbExportDefinition() {
		return dbExportDefinition;
	}

	/**
	 * Sets the export definition to edit in this menu.
	 *
	 * @param dbExportDefinition the export definition
	 */
	public void setDbExportDefinition(final DbExportDefinition dbExportDefinition) {
		this.dbExportDefinition = dbExportDefinition;
	}

	/**
	 * Creates the menu.
	 *
	 * @param parentMenu the parent menu
	 * @throws Exception if the menu cannot be created
	 */
	public ExportMenu(final ConsoleMenu parentMenu) throws Exception {
		super(parentMenu, "Export data");
	}

	/**
	 * Shows the menu in a loop until the user leaves it or starts the export.
	 *
	 * @return -1 to start the export, or 0 to return to the parent menu
	 * @throws Exception if the console input or output fails
	 */
	@Override
	public int show() throws Exception {
		try {
			ConsoleUtilities.clearScreen();

			ConsoleUtilities.printBoxed(DbExport.APPLICATION_NAME + " (v" + DbExport.VERSION.toString() + ")");

			System.out.println();

			System.out.println("Export data");
			System.out.println();
			printMessages();

			while (true) {
				while (dbExportDefinition.getDbVendor() == null) {
					try {
						final String dbVendorString = askForSelection("Please choose database vendor", Stream.of(DbVendor.values()).map(Enum::name).collect(Collectors.toList()));
						if (dbVendorString == null) {
							getParentMenu().getMessages().add("Canceled by user");
							return 0;
						} else {
							dbExportDefinition.setDbVendor(DbVendor.getDbVendorByName(dbVendorString));
						}
					} catch (final Exception e) {
						System.out.println(ConsoleUtilities.getAnsiColoredText(e.getMessage(), TextColor.Light_red));
					}
				}

				if (StringUtilities.isBlank(dbExportDefinition.getHostnameAndPort()) && dbExportDefinition.getDbVendor() != DbVendor.SQLite && dbExportDefinition.getDbVendor() != DbVendor.HSQL && dbExportDefinition.getDbVendor() != DbVendor.Derby) {
					System.out.println();
					System.out.println("Please enter database hostname and optional port separated by ':' (No port uses database vendors default port, Blank => Cancel)");
					String choice = new SimpleConsoleInput().withPrompt(" > ").readInput();
					choice = choice == null ? "" : choice.trim();
					if (StringUtilities.isBlank(choice)) {
						getParentMenu().getMessages().add("Canceled by user");
						return 0;
					} else {
						dbExportDefinition.setHostnameAndPort(choice);
					}
				}

				if (dbExportDefinition.getDbVendor() == DbVendor.SQLite || dbExportDefinition.getDbVendor() == DbVendor.Derby) {
					while (StringUtilities.isBlank(dbExportDefinition.getDbName())) {
						System.out.println();
						System.out.println("Please enter database filepath (Blank => Cancel)");
						String choice = new SimpleConsoleInput().withPrompt(" > ").readInput();
						choice = choice == null ? "" : choice.trim();
						if (StringUtilities.isBlank(choice)) {
							getParentMenu().getMessages().add("Canceled by user");
							return 0;
						} else if (!FileUtilities.isValidFilePath(choice)) {
							System.out.println(ConsoleUtilities.getAnsiColoredText("Not a valid filepath", TextColor.Light_red));
						} else if (!new File(choice).exists()) {
							System.out.println(ConsoleUtilities.getAnsiColoredText("Filepath does not exist", TextColor.Light_red));
						} else {
							dbExportDefinition.setDbName(choice);
						}
					}
				} else {
					while (StringUtilities.isBlank(dbExportDefinition.getDbName())) {
						System.out.println();
						System.out.println("Please enter database name (Blank => Cancel)");
						String choice = new SimpleConsoleInput().withPrompt(" > ").readInput();
						choice = choice == null ? "" : choice.trim();
						if (StringUtilities.isBlank(choice)) {
							getParentMenu().getMessages().add("Canceled by user");
							return 0;
						} else {
							dbExportDefinition.setDbName(choice);
						}
					}
				}

				if (StringUtilities.isBlank(dbExportDefinition.getUsername()) && dbExportDefinition.getDbVendor() != DbVendor.SQLite && dbExportDefinition.getDbVendor() != DbVendor.Derby) {
					System.out.println();
					System.out.println("Please enter database username (Blank => Cancel)");
					String choice = new SimpleConsoleInput().withPrompt(" > ").readInput();
					choice = choice == null ? "" : choice.trim();
					if (StringUtilities.isBlank(choice)) {
						if (dbExportDefinition.getDbVendor() == DbVendor.Cassandra) {
							dbExportDefinition.setUsername(null);
						} else {
							getParentMenu().getMessages().add("Canceled by user");
							return 0;
						}
					} else {
						dbExportDefinition.setUsername(choice);
					}
				}

				if (StringUtilities.isBlank(dbExportDefinition.getPassword()) && dbExportDefinition.getDbVendor() != DbVendor.SQLite && dbExportDefinition.getDbVendor() != DbVendor.HSQL && dbExportDefinition.getDbVendor() != DbVendor.Derby && (dbExportDefinition.getDbVendor() != DbVendor.Cassandra || dbExportDefinition.getUsername() != null)) {
					System.out.println();
					System.out.println("Please enter database password (Blank => Cancel)");
					final char[] passwordArray = new PasswordConsoleInput().withPrompt(" > ").readInput();
					if (StringUtilities.isBlank(passwordArray)) {
						getParentMenu().getMessages().add("Canceled by user");
						return 0;
					}
					dbExportDefinition.setPassword(passwordArray);
				}

				while (StringUtilities.isBlank(dbExportDefinition.getSqlStatementOrTablelist())) {
					System.out.println();
					System.out.println("Please enter export statement or comma-separated table list (tablename wildcards *? and !(=not, use as tablename prefix), Blank => Cancel)");
					String choice = new SimpleConsoleInput().withPrompt(" > ").readInput();
					choice = choice == null ? "" : choice.trim();
					if (StringUtilities.isBlank(choice)) {
						getParentMenu().getMessages().add("Canceled by user");
						return 0;
					} else {
						dbExportDefinition.setSqlStatementOrTablelist(choice);
					}
				}

				while (StringUtilities.isBlank(dbExportDefinition.getOutputpath())) {
					System.out.println();
					System.out.println("Please enter export filepath ('console' for output to terminal, Blank => Cancel)");
					String choice = new SimpleConsoleInput().withPrompt(" > ").readInput();
					choice = choice == null ? "" : choice.trim();
					if (StringUtilities.isBlank(choice)) {
						getParentMenu().getMessages().add("Canceled by user");
						return 0;
					} else if (!"console".equalsIgnoreCase(choice) && new File(choice).exists() && new File(choice).isFile()) {
						System.out.println(ConsoleUtilities.getAnsiColoredText("Filepath already exist", TextColor.Light_red));
					} else if (!"console".equalsIgnoreCase(choice) && !new File(choice).getAbsoluteFile().getParentFile().exists()) {
						// Via the absolute file, a file name without directory has no parent and failed with a NullPointerException
						System.out.println(ConsoleUtilities.getAnsiColoredText("Parent directory does not exist", TextColor.Light_red));
					} else {
						dbExportDefinition.setOutputpath(choice);
					}
				}

				ConsoleUtilities.clearScreen();

				ConsoleUtilities.printBoxed(DbExport.APPLICATION_NAME + " (v" + DbExport.VERSION.toString() + ")");

				System.out.println();

				System.out.println("Change parameters or start export");
				System.out.println();
				printMessages();

				final int bulletSize = 19;
				final int nameSize = 47;

				final List<String> autoCompletionStrings = new ArrayList<>();
				autoCompletionStrings.add("");

				System.out.println("  " + Utilities.rightPad("DB vendor:", bulletSize) + " " + dbExportDefinition.getDbVendor().name());
				if (dbExportDefinition.getDbVendor() != DbVendor.SQLite && dbExportDefinition.getDbVendor() != DbVendor.HSQL && dbExportDefinition.getDbVendor() != DbVendor.Derby) {
					System.out.println("  " + Utilities.rightPad("DB hostname:", bulletSize) + " " + dbExportDefinition.getHostnameAndPort());
				}
				if (dbExportDefinition.getDbVendor() == DbVendor.SQLite || dbExportDefinition.getDbVendor() == DbVendor.Derby) {
					System.out.println("  " + Utilities.rightPad("DB filepath:", bulletSize) + " " + dbExportDefinition.getDbName());
				} else {
					System.out.println("  " + Utilities.rightPad("DB name:", bulletSize) + " " + dbExportDefinition.getDbName());
				}
				if (dbExportDefinition.getDbVendor() != DbVendor.SQLite && dbExportDefinition.getDbVendor() != DbVendor.Derby) {
					System.out.println("  " + Utilities.rightPad("DB username:", bulletSize) + " " + (dbExportDefinition.getUsername() == null ? "<empty>" : dbExportDefinition.getUsername()));
				}
				System.out.println("  " + Utilities.rightPad("DB password:", bulletSize) + " " + (dbExportDefinition.getPassword() == null ? "<empty>" : "***"));

				if (dbExportDefinition.getDbVendor() == DbVendor.Oracle || dbExportDefinition.getDbVendor() == DbVendor.MySQL || dbExportDefinition.getDbVendor() == DbVendor.MariaDB) {
					System.out.println("  " + Utilities.rightPad("Secure connection:", bulletSize) + " " + (dbExportDefinition.isSecureConnection() ? "yes" : "no"));
					System.out.println("  " + Utilities.rightPad("TrustStore filepath:", bulletSize) + " " + (dbExportDefinition.getTrustStoreFile() == null ? "<none>" : dbExportDefinition.getTrustStoreFile().getAbsolutePath()));
					System.out.println("  " + Utilities.rightPad("TrustStore password:", bulletSize) + " " + (dbExportDefinition.getTrustStorePassword() == null ? "<empty>" : "***"));
					System.out.println();
				}

				System.out.println("  " + Utilities.rightPad("SQL statement:", bulletSize) + " " + dbExportDefinition.getSqlStatementOrTablelist());
				System.out.println("  " + Utilities.rightPad("Output filepath:", bulletSize) + " " + dbExportDefinition.getOutputpath());
				System.out.println();

				System.out.println("  " + Utilities.rightPad("reset)", bulletSize) + " " + "Reset basic database parameters");
				autoCompletionStrings.add("reset");
				System.out.println();

				if (dbExportDefinition.getDbVendor() == DbVendor.Oracle || dbExportDefinition.getDbVendor() == DbVendor.MySQL || dbExportDefinition.getDbVendor() == DbVendor.MariaDB) {
					System.out.println("  " + Utilities.rightPad("secure)", bulletSize) + " " + "Change setting for secure connection via SSL/TLS");
					autoCompletionStrings.add("secure");
					System.out.println("  " + Utilities.rightPad("truststore)", bulletSize) + " " + "Define TrustStore filepath (Optional)");
					autoCompletionStrings.add("truststore");
					System.out.println("  " + Utilities.rightPad("truststorepassword)", bulletSize) + " " + "Define TrustStore password");
					autoCompletionStrings.add("truststorepassword");
					System.out.println();
				}

				System.out.println();

				System.out.println("  " + Utilities.rightPad("x)", bulletSize) + " " + Utilities.rightPad("Exportformat:", nameSize) + dbExportDefinition.getDataType().name());
				autoCompletionStrings.add("x");
				if (dbExportDefinition.getDataType() == DataType.CSV || dbExportDefinition.getDataType() == DataType.XML) {
					System.out.println("  " + Utilities.rightPad("n)", bulletSize) + " " + Utilities.rightPad("Null value string:", nameSize) + "'" + dbExportDefinition.getNullValueString() + "'");
					autoCompletionStrings.add("n");
				}
				System.out.println("  " + Utilities.rightPad("file)", bulletSize) + " " + Utilities.rightPad("Read statement from file:", nameSize) + dbExportDefinition.isStatementFile());
				autoCompletionStrings.add("file");
				System.out.println("  " + Utilities.rightPad("l)", bulletSize) + " " + Utilities.rightPad("Log export information in .log files:", nameSize) + dbExportDefinition.isLog());
				autoCompletionStrings.add("l");
				System.out.println("  " + Utilities.rightPad("v)", bulletSize) + " " + Utilities.rightPad("Verbose terminal output:", nameSize) + dbExportDefinition.isVerbose());
				autoCompletionStrings.add("v");
				if (dbExportDefinition.getDataType() == DataType.PARQUET) {
					// For PARQUET the compression is the internal compression of the Parquet pages
					System.out.println("  " + Utilities.rightPad("compression)", bulletSize) + " " + Utilities.rightPad("Parquet compression:", nameSize) + dbExportDefinition.getCompressionName());
					autoCompletionStrings.add("compression");
				} else if (!"console".equalsIgnoreCase(dbExportDefinition.getOutputpath()) && dbExportDefinition.getDataType() != DataType.KDBX) {
					// A KDBX file is compressed and encrypted already
					System.out.println("  " + Utilities.rightPad("compression)", bulletSize) + " " + Utilities.rightPad("Output compression (zip, targz, tgz, gz, none) (Not for console output):", nameSize)
					+ (dbExportDefinition.getCompression() != null ? dbExportDefinition.getCompression().name() : "None"));
					autoCompletionStrings.add("compression");
					if (dbExportDefinition.getCompression() == FileCompressionType.ZIP) {
						System.out.println("  " + Utilities.rightPad("zippassword)", bulletSize) + " " + Utilities.rightPad("Zip file password:", nameSize) + (dbExportDefinition.getZipPassword() == null ? "<empty>" : "***"));
						autoCompletionStrings.add("zippassword");
						if (dbExportDefinition.getZipPassword() != null) {
							System.out.println("  " + Utilities.rightPad("zipcrypto)", bulletSize) + " " + Utilities.rightPad("Use weak ZipCrypto:", nameSize) + dbExportDefinition.isUseZipCrypto());
							autoCompletionStrings.add("zipcrypto");
						}
					}
				}
				System.out.println("  " + Utilities.rightPad("e)", bulletSize) + " " + Utilities.rightPad("Output encoding:", nameSize) + dbExportDefinition.getEncoding());
				autoCompletionStrings.add("e");
				// The CSV settings are only used for CSV (they were also offered for XML)
				if (dbExportDefinition.getDataType() == DataType.CSV) {
					System.out.println("  " + Utilities.rightPad("s)", bulletSize) + " " + Utilities.rightPad("CSV separator character:", nameSize) + dbExportDefinition.getSeparator());
					autoCompletionStrings.add("s");
					System.out.println("  " + Utilities.rightPad("q)", bulletSize) + " " + Utilities.rightPad("CSV string quote character:", nameSize) + dbExportDefinition.getStringQuote());
					autoCompletionStrings.add("q");
					System.out.println("  " + Utilities.rightPad("qe)", bulletSize) + " " + Utilities.rightPad("CSV string quote escape character:", nameSize) + dbExportDefinition.getStringQuoteEscapeCharacter());
					autoCompletionStrings.add("qe");
					System.out.println("  " + Utilities.rightPad("noescapesequences)", bulletSize) + " " + Utilities.rightPad("Use escape sequences (\\n, \\t) in CSV values:", nameSize) + dbExportDefinition.isInterpretEscapeSequences());
					autoCompletionStrings.add("noescapesequences");
					System.out.println("  " + Utilities.rightPad("a)", bulletSize) + " " + Utilities.rightPad("Always quote CSV value:", nameSize) + dbExportDefinition.isAlwaysQuote());
					autoCompletionStrings.add("a");
					System.out.println("  " + Utilities.rightPad("noheaders)", bulletSize) + " " + Utilities.rightPad("Don't export CSV headers:", nameSize) + dbExportDefinition.isNoHeaders());
					autoCompletionStrings.add("noheaders");
				}
				if (dbExportDefinition.getDataType() == DataType.JSON || dbExportDefinition.getDataType() == DataType.XML) {
					System.out.println("  " + Utilities.rightPad("i)", bulletSize) + " " + Utilities.rightPad("Indentation string:", nameSize) + dbExportDefinition.getIndentation());
					autoCompletionStrings.add("i");
				}
				if (dbExportDefinition.getDataType() == DataType.KDBX) {
					System.out.println("  " + Utilities.rightPad("kdbxpassword)", bulletSize) + " " + Utilities.rightPad("KDBX file password:", nameSize) + (dbExportDefinition.getKdbxPassword() == null ? "<empty>" : "***"));
					autoCompletionStrings.add("kdbxpassword");
					System.out.println("  " + Utilities.rightPad("kdbxgrouppath)", bulletSize) + " " + Utilities.rightPad("KDBX group path column:", nameSize) + (dbExportDefinition.getKdbxGroupPathColumnName() == null ? "<none>" : dbExportDefinition.getKdbxGroupPathColumnName()));
					autoCompletionStrings.add("kdbxgrouppath");
					System.out.println("  " + Utilities.rightPad("kdbxgroupseparator)", bulletSize) + " " + Utilities.rightPad("KDBX group path separator:", nameSize) + "'" + dbExportDefinition.getKdbxGroupPathSeparator() + "'");
					autoCompletionStrings.add("kdbxgroupseparator");
					System.out.println("  " + Utilities.rightPad("kdbxrootgroup)", bulletSize) + " " + Utilities.rightPad("KDBX root group name:", nameSize) + dbExportDefinition.getKdbxRootGroupName());
					autoCompletionStrings.add("kdbxrootgroup");
				}
				if (dbExportDefinition.getDbVendor() != DbVendor.SQLite) {
					System.out.println("  " + Utilities.rightPad("f)", bulletSize) + " " + Utilities.rightPad("Number and datetime format locale:", nameSize) + dbExportDefinition.getDateFormatLocale());
					autoCompletionStrings.add("f");
				}
				System.out.println("  " + Utilities.rightPad("blobfiles)", bulletSize) + " " + Utilities.rightPad("Create blob files:", nameSize) + dbExportDefinition.isCreateBlobFiles());
				autoCompletionStrings.add("blobfiles");
				System.out.println("  " + Utilities.rightPad("clobfiles)", bulletSize) + " " + Utilities.rightPad("Create clob files:", nameSize) + dbExportDefinition.isCreateClobFiles());
				autoCompletionStrings.add("clobfiles");
				// Beautify is also supported for XML (see DbExportDefinition.checkParameters())
				if (dbExportDefinition.getDataType() == DataType.CSV || dbExportDefinition.getDataType() == DataType.JSON || dbExportDefinition.getDataType() == DataType.XML) {
					System.out.println("  " + Utilities.rightPad("beautify)", bulletSize) + " " + Utilities.rightPad("Beautify output:", nameSize) + dbExportDefinition.isBeautify());
					autoCompletionStrings.add("beautify");
				}
				System.out.println("  " + Utilities.rightPad("structure)", bulletSize) + " " + Utilities.rightPad("Export the tables structure:", nameSize) + (dbExportDefinition.getExportStructureFilePath() != null));
				autoCompletionStrings.add("structure");
				System.out.println("  " + Utilities.rightPad("dbtz)", bulletSize) + " " + Utilities.rightPad("DatabaseTimeZone:", nameSize) + dbExportDefinition.getDatabaseTimeZone());
				autoCompletionStrings.add("dbtz");
				System.out.println("  " + Utilities.rightPad("edtz)", bulletSize) + " " + Utilities.rightPad("ExportDataTimeZone:", nameSize) + dbExportDefinition.getExportDataTimeZone());
				autoCompletionStrings.add("edtz");

				System.out.println();
				System.out.println("  " + Utilities.rightPad("params)", bulletSize) + " " + "Print parameters for later use (Includes passwords)");
				autoCompletionStrings.add("params");
				System.out.println("  " + Utilities.rightPad("start)", bulletSize) + " " + "Start export");
				autoCompletionStrings.add("start");

				String choice = new SimpleConsoleInput().withAutoCompletionStrings(autoCompletionStrings).withPrompt(" > ").readInput();
				choice = choice == null ? "" : choice.trim();
				if (StringUtilities.isBlank(choice)) {
					getParentMenu().getMessages().add("Canceled by user");
					return 0;
				} else if ("reset".equalsIgnoreCase(choice)) {
					dbExportDefinition.setDbVendor((DbVendor) null);
					dbExportDefinition.setHostnameAndPort(null);
					dbExportDefinition.setUsername(null);
					dbExportDefinition.setDbName(null);
					dbExportDefinition.setSqlStatementOrTablelist(null);
					dbExportDefinition.setPassword(null);
					dbExportDefinition.setSecureConnection(false);
					dbExportDefinition.setTrustStoreFile(null);
					dbExportDefinition.setTrustStorePassword(null);
				} else if ("secure".equalsIgnoreCase(choice)) {
					dbExportDefinition.setSecureConnection(!dbExportDefinition.isSecureConnection());
				} else if ("truststore".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter database TrustStore filepath (Blank => None)");
					String choiceTruststore = new SimpleConsoleInput().withPrompt(" > ").readInput();
					choiceTruststore = choiceTruststore == null ? "" : choiceTruststore.trim();
					if (StringUtilities.isBlank(choiceTruststore)) {
						dbExportDefinition.setTrustStoreFile(null);
					} else if (!FileUtilities.isValidFilePath(choiceTruststore)) {
						getErrors().add("Not a valid filepath");
					} else if (!new File(choiceTruststore).exists()) {
						getErrors().add("Filepath does not exist");
					} else {
						dbExportDefinition.setTrustStoreFile(new File(choiceTruststore));
					}
				} else if ("truststorepassword".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter TrustStore password (Blank => Empty)");
					final char[] passwordArray = new PasswordConsoleInput().withPrompt(" > ").readInput();
					dbExportDefinition.setTrustStorePassword(StringUtilities.isNotEmpty(passwordArray) ? passwordArray : null);
				} else if ("x".equalsIgnoreCase(choice)) {
					while (true) {
						try {
							final String importformatString = askForSelection("Please select exportformat", Stream.of(DataType.values()).map(Enum::name).collect(Collectors.toList()));
							if (importformatString == null) {
								getParentMenu().getMessages().add("Canceled by user");
							} else {
								dbExportDefinition.setDataType(DataType.getFromString(importformatString));
								// Format specific settings are rejected for other formats, so they must not survive a format change
								if (dbExportDefinition.getDataType() != DataType.PARQUET) {
									dbExportDefinition.setParquetCompression(null);
								}
								if (dbExportDefinition.getDataType() == DataType.PARQUET || dbExportDefinition.getDataType() == DataType.KDBX) {
									// PARQUET and KDBX are compressed internally, a file compression is rejected for them
									dbExportDefinition.setCompression(null);
									dbExportDefinition.setZipPassword(null);
								}
								if (dbExportDefinition.getDataType() != DataType.KDBX) {
									dbExportDefinition.setKdbxGroupPathColumnName(null);
									dbExportDefinition.setKdbxGroupPathSeparator(null);
									dbExportDefinition.setKdbxRootGroupName(null);
								}
							}
							break;
						} catch (final Exception e) {
							System.out.println(ConsoleUtilities.getAnsiColoredText(e.getMessage(), TextColor.Light_red));
						}
					}
				} else if ("n".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter null value string");
					final String nullValueString = new SimpleConsoleInput().withPrompt(" > ").readInput();
					dbExportDefinition.setNullValueString(nullValueString);
				} else if ("file".equalsIgnoreCase(choice)) {
					dbExportDefinition.setStatementFile(!dbExportDefinition.isStatementFile());
				} else if ("l".equalsIgnoreCase(choice)) {
					dbExportDefinition.setLog(!dbExportDefinition.isLog());
				} else if ("v".equalsIgnoreCase(choice)) {
					dbExportDefinition.setVerbose(!dbExportDefinition.isVerbose());
				} else if ("compression".equalsIgnoreCase(choice)) {
					if (dbExportDefinition.getDataType() == DataType.PARQUET) {
						while (true) {
							try {
								final String parquetCompressionString = askForSelection("Please select Parquet compression", Stream.of(ParquetCompression.values()).map(Enum::name).collect(Collectors.toList()));
								if (parquetCompressionString == null) {
									getParentMenu().getMessages().add("Canceled by user");
								} else {
									dbExportDefinition.setCompressionByName(parquetCompressionString);
								}
								break;
							} catch (final Exception e) {
								System.out.println(ConsoleUtilities.getAnsiColoredText(e.getMessage(), TextColor.Light_red));
							}
						}
					} else {
						System.out.println();
						System.out.println("Please enter compression type (zip, targz, tgz, gz, none)");
						final String compressionValueString = new SimpleConsoleInput().withPrompt(" > ").readInput();
						try {
							dbExportDefinition.setCompressionByName(compressionValueString);
						} catch (@SuppressWarnings("unused") final Exception e) {
							dbExportDefinition.setCompression(null);
						}
					}
				} else if ("zippassword".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter zip password");
					final char[] zipPasswordArray = new PasswordConsoleInput().withPrompt(" > ").readInput();
					dbExportDefinition.setZipPassword(zipPasswordArray);
				} else if ("kdbxpassword".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter KDBX password");
					final char[] kdbxPasswordArray = new PasswordConsoleInput().withPrompt(" > ").readInput();
					dbExportDefinition.setKdbxPassword(kdbxPasswordArray);
				} else if ("kdbxgrouppath".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter the name of the column containing the KDBX group path (Blank => No grouping)");
					final String groupPathColumnName = new SimpleConsoleInput().withPrompt(" > ").readInput();
					dbExportDefinition.setKdbxGroupPathColumnName(groupPathColumnName);
				} else if ("kdbxgroupseparator".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter the KDBX group path separator (Blank => '/')");
					final String groupPathSeparator = new SimpleConsoleInput().withPrompt(" > ").readInput();
					dbExportDefinition.setKdbxGroupPathSeparator(groupPathSeparator);
				} else if ("kdbxrootgroup".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter the KDBX root group name (Blank => 'Root')");
					final String rootGroupName = new SimpleConsoleInput().withPrompt(" > ").readInput();
					dbExportDefinition.setKdbxRootGroupName(rootGroupName);
				} else if ("zipcrypto".equalsIgnoreCase(choice)) {
					dbExportDefinition.setUseZipCrypto(!dbExportDefinition.isUseZipCrypto());
				} else if ("e".equalsIgnoreCase(choice)) {
					while (true) {
						System.out.println();
						System.out.println("Please enter output encoding");
						String encodingString = new SimpleConsoleInput().withPrompt(" > ").readInput();
						encodingString = encodingString == null ? "" : encodingString.trim();
						if (StringUtilities.isBlank(encodingString)) {
							getParentMenu().getMessages().add("Canceled by user");
							return 0;
						} else {
							try {
								dbExportDefinition.setEncoding(Charset.forName(encodingString));
								break;
							} catch (@SuppressWarnings("unused") final Exception e) {
								System.out.println(ConsoleUtilities.getAnsiColoredText("Unsupported encoding: " + encodingString, TextColor.Light_red));
							}
						}
					}
				} else if ("s".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter CSV separator character");
					String separatorString = new SimpleConsoleInput().withPrompt(" > ").readInput();
					separatorString = separatorString == null ? "" : separatorString;
					try {
						dbExportDefinition.setSeparator(separatorString.charAt(0));
					} catch (@SuppressWarnings("unused") final Exception e) {
						System.out.println(ConsoleUtilities.getAnsiColoredText("Invalid CSV separator character", TextColor.Light_red));
					}
				} else if ("q".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter CSV string quote character");
					String stringQuoteCharacterString = new SimpleConsoleInput().withPrompt(" > ").readInput();
					stringQuoteCharacterString = stringQuoteCharacterString == null ? "" : stringQuoteCharacterString;
					try {
						dbExportDefinition.setStringQuote(stringQuoteCharacterString.charAt(0));
					} catch (@SuppressWarnings("unused") final Exception e) {
						System.out.println(ConsoleUtilities.getAnsiColoredText("Invalid CSV string quote character", TextColor.Light_red));
					}
				} else if ("qe".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter CSV string quote escape character");
					String stringQuoteEscapeCharacterString = new SimpleConsoleInput().withPrompt(" > ").readInput();
					stringQuoteEscapeCharacterString = stringQuoteEscapeCharacterString == null ? "" : stringQuoteEscapeCharacterString;
					try {
						dbExportDefinition.setStringQuoteEscapeCharacter(stringQuoteEscapeCharacterString.charAt(0));
					} catch (@SuppressWarnings("unused") final Exception e) {
						System.out.println(ConsoleUtilities.getAnsiColoredText("Invalid CSV string quote character", TextColor.Light_red));
					}
				} else if ("noescapesequences".equalsIgnoreCase(choice)) {
					dbExportDefinition.setInterpretEscapeSequences(!dbExportDefinition.isInterpretEscapeSequences());
				} else if ("a".equalsIgnoreCase(choice)) {
					dbExportDefinition.setAlwaysQuote(!dbExportDefinition.isAlwaysQuote());
				} else if ("noheaders".equalsIgnoreCase(choice)) {
					dbExportDefinition.setNoHeaders(!dbExportDefinition.isNoHeaders());
				} else if ("i".equalsIgnoreCase(choice)) {
					System.out.println();
					System.out.println("Please enter indentation string");
					String indentationString = new SimpleConsoleInput().withPrompt(" > ").readInput();
					indentationString = indentationString == null ? "" : indentationString;
					dbExportDefinition.setIndentation(indentationString);
				} else if ("f".equalsIgnoreCase(choice)) {
					while (true) {
						System.out.println();
						System.out.println("Please enter output format locale");
						String localeString = new SimpleConsoleInput().withPrompt(" > ").readInput();
						localeString = localeString == null ? "" : localeString.trim();
						if (StringUtilities.isBlank(localeString)) {
							getParentMenu().getMessages().add("Canceled by user");
							return 0;
						} else {
							try {
								dbExportDefinition.setDateFormatLocale(Locale.forLanguageTag(localeString));
								break;
							} catch (@SuppressWarnings("unused") final Exception e) {
								System.out.println(ConsoleUtilities.getAnsiColoredText("Unsupported output format locale: " + localeString, TextColor.Light_red));
							}
						}
					}
				} else if ("blobfiles".equalsIgnoreCase(choice)) {
					dbExportDefinition.setCreateBlobFiles(!dbExportDefinition.isCreateBlobFiles());
				} else if ("clobfiles".equalsIgnoreCase(choice)) {
					dbExportDefinition.setCreateClobFiles(!dbExportDefinition.isCreateClobFiles());
				} else if ("beautify".equalsIgnoreCase(choice)) {
					dbExportDefinition.setBeautify(!dbExportDefinition.isBeautify());
				} else if ("structure".equalsIgnoreCase(choice)) {
					if (dbExportDefinition.getExportStructureFilePath() == null) {
						// Only the file name, its directory is derived from the output path (see DbExportDefinition.getExportStructureFilePath())
						// Without file extension, the export worker appends the extension of the data type (".sql" for SQL, otherwise ".json")
						final String exportStructureFilePath = "dbstructure_" + DateUtilities.formatDate("yyyy-MM-dd_HH-mm-ss", LocalDateTime.now());
						dbExportDefinition.setExportStructureFilePath(exportStructureFilePath);
					} else {
						dbExportDefinition.setExportStructureFilePath(null);
					}
				} else if ("dbtz".equalsIgnoreCase(choice)) {
					while (true) {
						System.out.println();
						System.out.println("Please enter database timezone");
						String dbtzString = new SimpleConsoleInput().withPrompt(" > ").readInput();
						dbtzString = dbtzString == null ? "" : dbtzString.trim();
						if (StringUtilities.isBlank(dbtzString)) {
							getParentMenu().getMessages().add("Canceled by user");
							return 0;
						} else {
							try {
								// TimeZone.getTimeZone() silently returns "GMT" for unknown IDs, ZoneId.of() rejects them
								dbExportDefinition.setDatabaseTimeZone(ZoneId.of(dbtzString).getId());
								break;
							} catch (@SuppressWarnings("unused") final Exception e) {
								System.out.println(ConsoleUtilities.getAnsiColoredText("Unsupported timezone: " + dbtzString, TextColor.Light_red));
							}
						}
					}
				} else if ("edtz".equalsIgnoreCase(choice)) {
					while (true) {
						System.out.println();
						System.out.println("Please enter export data timezone");
						String edtzString = new SimpleConsoleInput().withPrompt(" > ").readInput();
						edtzString = edtzString == null ? "" : edtzString.trim();
						if (StringUtilities.isBlank(edtzString)) {
							getParentMenu().getMessages().add("Canceled by user");
							return 0;
						} else {
							try {
								dbExportDefinition.setExportDataTimeZone(ZoneId.of(edtzString).getId());
								break;
							} catch (@SuppressWarnings("unused") final Exception e) {
								System.out.println(ConsoleUtilities.getAnsiColoredText("Unsupported timezone: " + edtzString, TextColor.Light_red));
							}
						}
					}
				} else if ("params".equalsIgnoreCase(choice)) {
					getParentMenu().getMessages().add("Parameters: " + dbExportDefinition.toParamsString());
					return 0;
				} else if ("start".equalsIgnoreCase(choice)) {
					return -1;
				} else {
					System.out.println(ConsoleUtilities.getAnsiColoredText("Invalid selection: " + choice, TextColor.Light_red));
				}
			}
		} catch (final Exception e) {
			e.printStackTrace();
			System.exit(1);
			return 0;
		}
	}
}
