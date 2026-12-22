import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;

public class CompositeWritable implements Writable {

    private Text id = new Text();
    private Text value = new Text();

    public CompositeWritable() {
    }

    public CompositeWritable(String id, String value) {
        this.id.set(id);
        this.value.set(value);
    }

    public void set(String id, String value) {
        this.id.set(id);
        this.value.set(value);
    }

    public String getId() {
        return id.toString();
    }

    public String getValue() {
        return value.toString();
    }

    @Override
    public void write(DataOutput out) throws IOException {
        id.write(out);
        value.write(out);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        id.readFields(in);
        value.readFields(in);
    }

    @Override
    public String toString() {
        return id.toString() + "\t" + value.toString();
    }
}
