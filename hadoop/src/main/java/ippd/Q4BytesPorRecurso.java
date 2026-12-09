package ippd;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Q4 (Opcional em Hadoop): Soma dos bytes transferidos por recurso.
 */
public class Q4BytesPorRecurso extends Configured implements Tool {

    public static class BytesMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private final Text recursoKey = new Text();
        private final LongWritable bytesVal = new LongWritable();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String[] fields = LogParser.parseLine(value.toString());
            if (fields != null) {
                try {
                    long bytes = Long.parseLong(fields[LogParser.IDX_BYTES]);
                    recursoKey.set(fields[LogParser.IDX_RECURSO]);
                    bytesVal.set(bytes);
                    context.write(recursoKey, bytesVal);
                } catch (NumberFormatException ignored) {
                    // Ignora linhas com campo bytes não numérico
                }
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: Q4BytesPorRecurso <entrada_hdfs> <saida_hdfs>");
            return 1;
        }
        return JobHelper.runSumJob(
                getConf(),
                "Q4 - Bytes por Recurso",
                Q4BytesPorRecurso.class,
                BytesMapper.class,
                args[0],
                args[1]);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new Q4BytesPorRecurso(), args);
        System.exit(exitCode);
    }
}
