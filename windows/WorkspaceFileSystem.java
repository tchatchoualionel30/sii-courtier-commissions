package sii.local;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.util.Shell;

/** Local Windows files retain the ACL inherited from the workspace. */
public final class WorkspaceFileSystem extends RawLocalFileSystem {
    @Override
    public FileStatus[] listStatus(Path path) throws IOException {
        if (!Shell.WINDOWS) {
            return super.listStatus(path);
        }
        FileStatus racine = getFileStatus(path);
        if (!racine.isDirectory()) {
            return new FileStatus[] {racine};
        }
        File[] fichiers = pathToFile(path).listFiles();
        if (fichiers == null) {
            throw new IOException("Impossible de lister " + path);
        }
        List<FileStatus> catalogue = new ArrayList<>(fichiers.length);
        for (File fichier : fichiers) {
            catalogue.add(getFileStatus(new Path(fichier.toURI())));
        }
        return catalogue.toArray(FileStatus[]::new);
    }

    @Override
    public void setPermission(Path path, FsPermission permission) throws IOException {
        if (!Shell.WINDOWS) {
            super.setPermission(path, permission);
        }
    }
}
