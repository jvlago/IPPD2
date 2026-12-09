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
 * Q3: Quantidade de acessos por status HTTP.
 */
public class Q3AcessosPorStatus extends Configured implements Tool {

    public static class StatusMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final LongWritable ONE = new LongWritable(1L);
        private final Text statusKey = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String[] fields = LogParser.parseLine(value.toString());
            if (fields != null) {
                statusKey.set(fields[LogParser.IDX_STATUS]);
                context.write(statusKey, ONE);
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: Q3AcessosPorStatus <entrada_hdfs> <saida_hdfs>");
            return 1;
        }
        return JobHelper.runSumJob(
                getConf(),
                "Q3 - Acessos por Status HTTP",
                Q3AcessosPorStatus.class,
                StatusMapper.class,
                args[0],
                args[1]);
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new Q3AcessosPorStatus(), args);
        System.exit(exitCode);
    }
}
