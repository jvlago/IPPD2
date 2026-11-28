package ippd;

/**
 * Utilitário simples para validação e extração de campos do CSV de logs de acesso.
 * Formato esperado: timestamp,ip,recurso,status,bytes
 */
public final class LogParser {

    public static final int IDX_TIMESTAMP = 0;
    public static final int IDX_IP = 1;
    public static final int IDX_RECURSO = 2;
    public static final int IDX_STATUS = 3;
    public static final int IDX_BYTES = 4;

    private LogParser() {
    }

    /**
     * Faz o parsing de uma linha do CSV.
     * Retorna null caso a linha seja vazia, seja o cabeçalho ou esteja malformada.
     */
    public static String[] parseLine(String line) {
        if (line == null) {
            return null;
        }
        String trimmed = line.trim();
        if (trimmed.isEmpty() || trimmed.startsWith("timestamp,")) {
            return null;
        }
        String[] fields = trimmed.split(",", -1);
        if (fields.length < 5) {
            return null;
        }
        return fields;
    }
}
