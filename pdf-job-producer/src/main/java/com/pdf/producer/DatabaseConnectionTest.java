
package com.pdf.producer;

import java.io.FileInputStream;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Properties;

public class DatabaseConnectionTest {

    public static void main(String[] args) {

        Properties properties = new Properties();

        try (FileInputStream input =
                     new FileInputStream("config/producer.properties")) {

            properties.load(input);

            String url = properties.getProperty("postgres.url")
                    + "?sslmode=" + properties.getProperty("postgres.sslmode")
                    + "&sslrootcert=" + properties.getProperty("postgres.sslrootcert")
                    + "&sslcert=" + properties.getProperty("postgres.sslcert")
                    + "&sslkey=" + properties.getProperty("postgres.sslkey");

            System.out.println("Connecting to PostgreSQL through PgBouncer...");

            try (Connection connection = DriverManager.getConnection(
                    url,
                    properties.getProperty("postgres.username"),
                    properties.getProperty("postgres.password"))) {

                System.out.println("PostgreSQL JDBC connection successful!");
                System.out.println("Database: " + connection.getCatalog());
                System.out.println("Connection valid: " + connection.isValid(5));

            }

        } catch (Exception e) {

            System.err.println("Database connection failed:");
            e.printStackTrace();

            System.exit(1);
        }
    }
}
