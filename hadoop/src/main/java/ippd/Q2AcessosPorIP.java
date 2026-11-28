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
 * Q2: Quantidade de acessos por IP.
 * Mapeador emite pares (IP, 1) e Redutor/Combiner soma as contagens por IP.
 */
public class Q2AcessosPorIP extends Configured implements Tool {

    public static class IpMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final LongWritable ONE = new LongWritable(1L);
        private final Text ipKey = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String[] fields = LogParser.parseLine(value.toString());
            if (fields != null) {
                ipKey.set(fields[LogParser.IDX_IP]);
                context.write(ipKey, ONE);
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: Q2AcessosPorIP <entrada_hdfs> <saida_hdfs>");
            return 1;
        }
        return JobHelper.runSumJob(
                getConf(),
                "Q2 - Acessos por IP",
                Q2AcessosPorIP.class,
                IpMapper.class,
                args[0],
                args[1]);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new Q2AcessosPorIP(), args);
        System.exit(exitCode);
    }
}
